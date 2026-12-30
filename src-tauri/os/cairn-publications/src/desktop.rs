use super::*;
use cairn_common::executor_protocol::PublicationKind;
use cairn_db::storage::publications::{
    platform_status, platforms_summary, CarriedPublish, RELEASE_PLATFORMS,
};
use futures_util::{FutureExt as _, StreamExt as _};
use std::collections::BTreeSet;

use cairn_core::config::project_settings::{DesktopBuilder, DesktopPublishSettings};
use cairn_core::messages::queued::DeliveryUrgency;

const LEG_SCRIPT: &str = "scripts/desktop-release-leg.ts";

#[doc(hidden)]
pub const WINDOWS: &str = "x86_64-pc-windows-msvc";

#[doc(hidden)]
pub const DESKTOP_TARGETS: [&str; 3] =
    ["aarch64-apple-darwin", "x86_64-unknown-linux-gnu", WINDOWS];

pub(super) const DEADLINE: Duration = Duration::from_secs(8 * 60 * 60);

pub(super) const WINDOWS_POLL: Duration = Duration::from_secs(60);
pub(super) const WINDOWS_BOUND: Duration = Duration::from_secs(6 * 60 * 60);

pub(super) const RELEASE_LAG: Duration = Duration::from_secs(48 * 60 * 60);

#[doc(hidden)]
pub fn release_lag(
    version: &str,
    landed_ms: Option<i64>,
    released: bool,
    in_flight: bool,
    now_ms: i64,
) -> Option<String> {
    let landed_ms = landed_ms?;
    let waited = Duration::from_millis(now_ms.saturating_sub(landed_ms).max(0) as u64);
    if released || in_flight || waited < RELEASE_LAG {
        return None;
    }
    Some(format!(
        "main has been at Cairn {version} for {} hours since its bump landed, and no desktop release of it is verified public on every platform or running. Accept the declared `release` for {version} to publish it.",
        waited.as_secs() / 3600
    ))
}

const CUSTODY: PublicationCustody = PublicationCustody {
    publisher_required: true,
    kind: PublicationKind::DesktopRelease,
};

const RELEASE_MACHINE: TargetSpec = TargetSpec {
    triple: "x86_64-unknown-linux-gnu",
    os: "linux",
    builder_arch: "x86_64",
};

struct FleetTarget {
    spec: TargetSpec,
    phases: &'static [&'static str],
    shadow_phases: &'static [&'static str],
}

static FLEET_TARGETS: [FleetTarget; 2] = [
    FleetTarget {
        spec: TargetSpec {
            triple: "aarch64-apple-darwin",
            os: "macos",
            builder_arch: "aarch64",
        },
        phases: &["build", "sign", "publish"],
        shadow_phases: &["build", "sign"],
    },
    FleetTarget {
        spec: RELEASE_MACHINE,
        phases: &["build", "publish"],
        shadow_phases: &["build"],
    },
];

// WHY: A fleet build hides its cargo work from the command classifier, so as interactive work it
// would be admitted without a live-memory check, on a host other executors compile on.
fn leg_priority(trigger: &str, mode: &str, target: &str) -> CellPriority {
    let fleet_build = FLEET_TARGETS
        .iter()
        .any(|fleet| fleet.spec.triple == target);
    if trigger == "accepted" && mode == "live" && !fleet_build {
        CellPriority::AgentInteractive
    } else {
        CellPriority::ReviewCheck
    }
}

pub(super) fn validate_settings_for(
    desktop: Option<&DesktopPublishSettings>,
    channel: &str,
) -> Result<(), String> {
    if channel != "dev" {
        return validate_settings(desktop);
    }
    let darwin = FLEET_TARGETS[0].spec.triple;
    let declared = desktop.filter(|desktop| !desktop.targets.is_empty());
    if let Some(desktop) = declared {
        validate_builders(desktop)?;
    }
    match declared.and_then(|desktop| desktop.targets.get(darwin)) {
        Some(DesktopBuilder::Fleet) => Ok(()),
        _ => Err(format!(
            "a dev release builds {darwin} on the fleet, which the release commit's publish.desktop.targets does not declare"
        )),
    }
}

pub(super) fn validate_settings(desktop: Option<&DesktopPublishSettings>) -> Result<(), String> {
    let Some(desktop) = desktop.filter(|desktop| !desktop.targets.is_empty()) else {
        return Err(
            "no desktop targets declared: the release commit's .cairn/config.yaml has no publish.desktop.targets"
                .into(),
        );
    };
    validate_builders(desktop)?;
    let missing: Vec<&str> = DESKTOP_TARGETS
        .into_iter()
        .filter(|triple| !desktop.targets.contains_key(*triple))
        .collect();
    if !missing.is_empty() {
        return Err(format!(
            "publish.desktop.targets must name every desktop target, and lacks {}: no release ships without one",
            missing.join(", ")
        ));
    }
    Ok(())
}

fn validate_builders(desktop: &DesktopPublishSettings) -> Result<(), String> {
    for (triple, builder) in &desktop.targets {
        if !DESKTOP_TARGETS.contains(&triple.as_str()) {
            return Err(format!(
                "publish.desktop.targets names unknown target `{triple}`; expected {}",
                DESKTOP_TARGETS.join(", ")
            ));
        }
        match (triple == WINDOWS, builder) {
            (true, DesktopBuilder::Fleet) => {
                return Err(format!(
                    "publish.desktop.targets cannot build {WINDOWS} on the fleet yet: {}",
                    plan::WINDOWS_LIVE_REFUSAL
                ))
            }
            (false, DesktopBuilder::GithubActions) => {
                return Err(format!(
                    "publish.desktop.targets: only {WINDOWS} builds in GitHub Actions; {triple} builds on the fleet"
                ))
            }
            _ => {}
        }
    }
    Ok(())
}

pub(super) fn notify_of(desktop: Option<&DesktopPublishSettings>) -> Option<String> {
    desktop.and_then(|desktop| desktop.notify.clone())
}

#[doc(hidden)]
pub trait ReleaseEffects: Send + Sync {
    fn tag(
        &self,
        tag: String,
        commit: String,
        for_mirror: bool,
    ) -> futures_util::future::BoxFuture<
        '_,
        Result<(cairn_core_base::jj::ReleaseTag, Vec<u8>), String>,
    >;
    fn notify(
        &self,
        content: String,
        urgency: DeliveryUrgency,
        key: String,
    ) -> futures_util::future::BoxFuture<'_, ()>;
}

pub(super) struct FleetEffects {
    pub orch: Orchestrator,
    pub project_id: String,
    pub store: PathBuf,
    pub notify: Option<String>,
}

impl ReleaseEffects for FleetEffects {
    fn tag(
        &self,
        tag: String,
        commit: String,
        for_mirror: bool,
    ) -> futures_util::future::BoxFuture<
        '_,
        Result<(cairn_core_base::jj::ReleaseTag, Vec<u8>), String>,
    > {
        let jj = cairn_core_base::jj::environment(&self.orch.jj_binary_path, &self.orch.config_dir);
        let store = self.store.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let message = format!("Cairn {tag}");
                let outcome =
                    cairn_core_base::jj::push_release_tag(&jj, &store, &tag, &commit, &message)?;
                let bytes = if for_mirror {
                    cairn_core_base::jj::read_release_tag(&jj, &store, &tag, &commit)?
                } else {
                    Vec::new()
                };
                Ok((outcome, bytes))
            })
            .await
            .map_err(|error| format!("the tag push panicked: {error}"))?
        })
    }

    fn notify(
        &self,
        content: String,
        urgency: DeliveryUrgency,
        key: String,
    ) -> futures_util::future::BoxFuture<'_, ()> {
        Box::pin(async move {
            let Some(thread) = self.notify.as_deref() else {
                log::warn!("desktop release (no publish.desktop.notify thread): {content}");
                return;
            };
            if let Err(error) = deliver_notice(
                &self.orch,
                &self.project_id,
                thread,
                &content,
                urgency,
                &key,
            )
            .await
            {
                log::warn!(
                    "desktop release: could not message {thread}: {error}; it said: {content}"
                );
            }
        })
    }
}

pub(super) async fn deliver_notice(
    orch: &Orchestrator,
    project_id: &str,
    thread: &str,
    content: &str,
    urgency: DeliveryUrgency,
    key: &str,
) -> Result<(), String> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    let uri = thread.to_string();
    let found = db
        .write(move |conn| {
            let uri = uri.clone();
            Box::pin(async move {
                cairn_core::threads::resolve_parent_thread_uri_conn(conn, &uri).await
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    let (thread_id, _, _) =
        found.ok_or_else(|| format!("publish.desktop.notify names no thread: {thread}"))?;
    let job = cairn_core::threads::ensure_thread_session(&db, &thread_id).await?;
    let (orch, content, key) = (orch.clone(), content.to_string(), key.to_string());
    tokio::task::spawn_blocking(move || {
        cairn_core::messages::delivery::queue_system_direct_once_to_job(
            &orch, &job, &content, urgency, &key,
        )
    })
    .await
    .map_err(|error| format!("the notice delivery panicked: {error}"))?
}

pub(super) struct Release<'a> {
    pub actor: &'a Actor,
    pub context: &'a ProjectContext,
    pub publication: &'a Publication,
    pub commit: &'a str,
    pub effects: &'a dyn ReleaseEffects,
    pub windows_poll: Duration,
    pub windows_bound: Duration,
}

struct Carried {
    target: String,
    from: String,
    assets: Vec<LegAsset>,
    artifact_location: Option<String>,
}

impl From<CarriedPublish> for Carried {
    fn from(earlier: CarriedPublish) -> Self {
        Self {
            from: format!("publication {}", earlier.publication_id),
            target: earlier.target,
            assets: earlier.assets,
            artifact_location: earlier.artifact_location,
        }
    }
}

struct PublicTarget {
    triple: &'static str,
    assets: Vec<LegAsset>,
    live: bool,
}

#[derive(Default)]
struct PublicRelease {
    url: Option<String>,
    targets: Vec<PublicTarget>,
}

impl PublicRelease {
    fn read(plan: &Value) -> Result<Option<Self>, String> {
        if plan["published"] != true {
            return Ok(None);
        }
        let mut targets = Vec::new();
        for entry in plan["targets"].as_array().into_iter().flatten() {
            let Some(triple) = DESKTOP_TARGETS
                .into_iter()
                .find(|triple| entry["target"] == *triple)
            else {
                continue;
            };
            if entry["published"].is_null() {
                continue;
            }
            targets.push(PublicTarget {
                triple,
                assets: serde_json::from_value(entry["published"]["assets"].clone())
                    .map_err(|error| format!("the plan's published {triple} assets: {error}"))?,
                live: entry["published"]["live"] == true,
            });
        }
        Ok(Some(Self {
            url: plan["releaseUrl"].as_str().map(str::to_string),
            targets,
        }))
    }

    // WHY: A tag cut before releases could be partial has a plan that names no published targets,
    // and its release was only ever made public whole.
    fn complete(&self) -> bool {
        self.targets.is_empty()
            || DESKTOP_TARGETS.iter().all(|triple| {
                self.targets
                    .iter()
                    .any(|held| held.triple == *triple && held.live)
            })
    }

    fn live(&self) -> BTreeMap<&'static str, Vec<LegAsset>> {
        self.targets
            .iter()
            .filter(|held| held.live)
            .map(|held| (held.triple, held.assets.clone()))
            .collect()
    }

    fn carried(&self) -> Vec<Carried> {
        self.targets
            .iter()
            .map(|held| Carried {
                target: held.triple.into(),
                from: "the public release".into(),
                assets: held.assets.clone(),
                artifact_location: self.url.clone(),
            })
            .collect()
    }
}

fn pass_name<'a>(targets: impl Iterator<Item = &'a &'static str>) -> String {
    let held: BTreeSet<&str> = targets.copied().collect();
    if held.len() == RELEASE_PLATFORMS.len() {
        return ALL_TARGETS.into();
    }
    RELEASE_PLATFORMS
        .iter()
        .filter(|platform| held.contains(platform.triple))
        .map(|platform| platform.name)
        .collect::<Vec<_>>()
        .join("-")
}

fn label_of(triple: &str) -> &str {
    RELEASE_PLATFORMS
        .iter()
        .find(|platform| platform.triple == triple)
        .map_or(triple, |platform| platform.label)
}

const FIRST_PASS_SEQ: i64 = 100;
const COMPLETE_PASS_SEQ: i64 = 1_000;

struct TargetOutcome {
    published: bool,
    assets: Vec<LegAsset>,
}

impl Release<'_> {
    fn version(&self) -> &str {
        self.publication.version.as_deref().unwrap_or_default()
    }

    fn rehearsal(&self) -> bool {
        self.publication.mode == "shadow"
    }

    // WHY: The dev version has a prerelease suffix, which Windows MSI's numeric version cannot carry.
    fn dev(&self) -> bool {
        self.publication.channel == "dev"
    }

    fn fleet_targets(&self) -> &'static [FleetTarget] {
        if self.dev() {
            &FLEET_TARGETS[..1]
        } else {
            &FLEET_TARGETS
        }
    }

    fn uri(&self) -> String {
        cairn_uri::build_project_publication_uri(&self.actor.project_key, &self.publication.id)
    }

    fn notice_key(&self, about: &str) -> String {
        format!(
            "desktop-release:{}:{about}",
            self.publication.act_id.as_deref().unwrap_or_default()
        )
    }

    pub(super) async fn run(&self) -> Result<String, String> {
        let Some(act_id) = self.publication.act_id.as_deref() else {
            return Err("a desktop release names no accepting act".into());
        };
        if self.publication.version.is_none() {
            return Err("a desktop release names no version".into());
        }
        let started_ms = ledger::act_started_at(&self.actor.db, act_id)
            .await
            .map_err(|error| error.to_string())?
            .unwrap_or(self.publication.created_at);
        let remaining = DEADLINE.saturating_sub(Duration::from_millis(
            now_ms().saturating_sub(started_ms).max(0) as u64,
        ));
        let driven = self.drive();
        tokio::pin!(driven);
        let deadline = tokio::time::sleep(remaining);
        tokio::pin!(deadline);
        let mut warned = false;
        loop {
            tokio::select! {
                summary = &mut driven => return summary,
                _ = &mut deadline, if !warned => {
                    warned = true;
                    self.effects
                        .notify(
                            format!(
                                "Cairn {} has not finished releasing {} hours after it started: {}",
                                self.version(),
                                DEADLINE.as_secs() / 3600,
                                self.uri()
                            ),
                            DeliveryUrgency::Queue,
                            self.notice_key("deadline"),
                        )
                        .await;
                }
            }
        }
    }

    async fn drive(&self) -> Result<String, String> {
        self.lay_out(&[(ALL_TARGETS, "plan")], 0).await?;
        let (plan, documents) = self
            .place(
                ALL_TARGETS,
                "plan",
                &[],
                self.command("plan", None),
                SHORT_TIMEOUT_MS,
                Vec::new(),
            )
            .await?;
        let stopped = if plan[0] != LegVerdict::Succeeded {
            Some("plan did not succeed".to_string())
        } else {
            let document = documents.last();
            if let Some(document) = document {
                ledger::record_plan(
                    &self.actor.db,
                    &self.publication.id,
                    None,
                    None,
                    Some(document),
                )
                .await
                .map_err(|error| error.to_string())?;
            }
            let public = match document.filter(|_| !self.rehearsal()) {
                Some(document) => PublicRelease::read(document)?,
                None => None,
            };
            match public {
                Some(_) if self.dev() => {
                    self.lay_out(&[(ALL_TARGETS, "verify")], 1).await?;
                    self.verify(ALL_TARGETS).await?
                }
                Some(public) if public.complete() => {
                    self.lay_out(&[(ALL_TARGETS, "tag"), (ALL_TARGETS, "verify")], 1)
                        .await?;
                    self.resume().await?
                }
                public => {
                    let carried: Vec<Carried> = match &public {
                        Some(public) => public.carried(),
                        None if self.rehearsal() => Vec::new(),
                        None => ledger::earlier_desktop_publishes(
                            &self.actor.db,
                            &self.publication.project_id,
                            self.version(),
                            self.commit,
                            &self.publication.id,
                        )
                        .await
                        .map_err(|error| error.to_string())?
                        .into_iter()
                        .map(Carried::from)
                        .collect(),
                    };
                    self.lay_out(&self.layout(&carried, public.as_ref()), 1)
                        .await?;
                    if self.rehearsal() || self.dev() {
                        self.legs(&carried).await?
                    } else {
                        self.lay_out(
                            &[
                                (ALL_TARGETS, "combine"),
                                (ALL_TARGETS, "publish"),
                                (ALL_TARGETS, "verify"),
                            ],
                            COMPLETE_PASS_SEQ,
                        )
                        .await?;
                        self.release_as_ready(&carried, public).await?
                    }
                }
            }
        };
        if self.actor.interrupted.load(Ordering::SeqCst) {
            return Ok(format!(
                "Cairn {} was interrupted by a runner stop",
                self.version()
            ));
        }
        let what = if self.rehearsal() {
            "rehearsal"
        } else {
            "release"
        };
        match stopped {
            None => {
                if !self.rehearsal() {
                    let published = if self.dev() {
                        "published to the dev channel and verified"
                    } else {
                        "published and verified for macOS, Linux and Windows"
                    };
                    self.effects
                        .notify(
                            format!("Cairn {} is {published}: {}", self.version(), self.uri()),
                            DeliveryUrgency::Passive,
                            self.notice_key("released"),
                        )
                        .await;
                }
                Ok(format!("Cairn {} {what} succeeded", self.version()))
            }
            Some(stop) => {
                let deferred = LegVerdict::Deferred(format!("deferred: {stop}"));
                let legs = self.recorded_legs().await?;
                for row in legs.iter().filter(|row| row.state == "queued") {
                    settle_leg(
                        self.actor,
                        self.publication,
                        &row.target,
                        &row.leg,
                        &deferred,
                    )
                    .await?;
                }
                if !self.rehearsal() && !self.dev() {
                    let legs = self.recorded_legs().await?;
                    if RELEASE_PLATFORMS
                        .iter()
                        .any(|platform| platform_status(&legs, platform).is_public())
                    {
                        return Ok(format!(
                            "Cairn {} partially released: {} ({stop})",
                            self.version(),
                            platforms_summary(&legs)
                        ));
                    }
                }
                Ok(format!("Cairn {} {what} stopped: {stop}", self.version()))
            }
        }
    }

    async fn recorded_legs(&self) -> Result<Vec<PublicationLeg>, String> {
        ledger::legs(&self.actor.db, &self.publication.id)
            .await
            .map_err(|error| error.to_string())
    }

    async fn lay_out(&self, rows: &[(&str, &str)], first: i64) -> Result<(), String> {
        for (offset, (target, leg)) in rows.iter().enumerate() {
            add_leg(
                self.actor,
                self.publication,
                target,
                leg,
                first + offset as i64,
                !self.rehearsal(),
            )
            .await?;
        }
        Ok(())
    }

    fn layout(
        &self,
        carried: &[Carried],
        public: Option<&PublicRelease>,
    ) -> Vec<(&'static str, &'static str)> {
        let mut rows = Vec::new();
        if self.rehearsal() {
            for target in self.fleet_targets() {
                rows.extend(
                    target
                        .shadow_phases
                        .iter()
                        .map(|leg| (target.spec.triple, *leg)),
                );
            }
            return rows;
        }
        if self.dev() {
            for target in self.fleet_targets() {
                if carried
                    .iter()
                    .any(|carried| carried.target == target.spec.triple)
                {
                    rows.push((target.spec.triple, "publish"));
                } else {
                    rows.extend(target.phases.iter().map(|leg| (target.spec.triple, *leg)));
                }
            }
            rows.extend(
                ["combine", "publish", "verify"]
                    .into_iter()
                    .map(|leg| (ALL_TARGETS, leg)),
            );
            return rows;
        }
        rows.push((ALL_TARGETS, "tag"));
        for target in &FLEET_TARGETS {
            if carried
                .iter()
                .any(|carried| carried.target == target.spec.triple)
            {
                rows.push((target.spec.triple, "publish"));
            } else {
                rows.extend(target.phases.iter().map(|leg| (target.spec.triple, *leg)));
            }
        }
        if !public.is_some_and(|public| public.live().contains_key(WINDOWS)) {
            rows.push((WINDOWS, "build"));
        }
        if public.is_none() {
            rows.push((ALL_TARGETS, "mirror"));
        }
        rows
    }

    async fn resume(&self) -> Result<Option<String>, String> {
        if self.tag(false).await?.is_none() {
            return Ok(Some("the tag was not pushed".into()));
        }
        self.verify(ALL_TARGETS).await
    }

    async fn verify(&self, pass: &str) -> Result<Option<String>, String> {
        let (verify, _) = self
            .place(
                pass,
                "verify",
                &[],
                self.pass_command("verify", pass),
                SHORT_TIMEOUT_MS,
                Vec::new(),
            )
            .await?;
        Ok((verify[0] != LegVerdict::Succeeded)
            .then(|| "the public release did not verify".to_string()))
    }

    async fn legs(&self, carried: &[Carried]) -> Result<Option<String>, String> {
        if self.rehearsal() {
            let outcomes = futures_util::future::join_all(
                self.fleet_targets()
                    .iter()
                    .map(|target| self.fleet_target(target, carried)),
            )
            .await;
            for outcome in outcomes {
                if !outcome?.published {
                    return Ok(Some("a target did not build and sign".into()));
                }
            }
            return Ok(None);
        }
        let mut expectation = BTreeMap::new();
        for target in self.fleet_targets() {
            let outcome = self.fleet_target(target, carried).await?;
            if !outcome.published {
                return Ok(Some("a target did not publish".into()));
            }
            expectation.insert(target.spec.triple, outcome.assets);
        }
        self.combine_and_verify(ALL_TARGETS, &expectation).await
    }

    async fn release_as_ready(
        &self,
        carried: &[Carried],
        public: Option<PublicRelease>,
    ) -> Result<Option<String>, String> {
        let Some(tag_bytes) = self.tag(public.is_none()).await? else {
            return Ok(Some("the release tag was not ready for mirroring".into()));
        };
        let mut to_mirror = public.is_none().then_some(tag_bytes);
        let mut ready = public.map(|public| public.live()).unwrap_or_default();
        let mut attempted = ready.len();
        let mut seq = FIRST_PASS_SEQ;
        let mut announced = false;
        let halted = AtomicBool::new(false);

        let mut targets = futures_util::stream::FuturesUnordered::new();
        for target in &FLEET_TARGETS {
            let triple = target.spec.triple;
            if ready.contains_key(triple) {
                self.fleet_target(target, carried).await?;
                continue;
            }
            targets.push(async move { (triple, self.fleet_target(target, carried).await) }.boxed());
        }
        if !ready.contains_key(WINDOWS) {
            targets.push(async { (WINDOWS, self.windows(&halted).await) }.boxed());
        }

        let mut running = None;
        if !ready.is_empty() {
            let pass = pass_name(ready.keys());
            self.lay_out(&[(pass.as_str(), "verify")], seq).await?;
            seq += 1;
            running = Some(async move { (self.verify(&pass).await, pass) }.boxed());
        }
        let mut unpublished: Vec<&str> = Vec::new();
        let mut pass_stop: Option<String> = None;
        let mut broken: Option<String> = None;
        loop {
            let mut arrived = Vec::new();
            // WHY: targets that finished together share one pass.
            while let Some(Some(next)) = targets.next().now_or_never() {
                arrived.push(next);
            }
            if arrived.is_empty() {
                let stopping = broken.is_some()
                    || halted.load(Ordering::SeqCst)
                    || self.actor.interrupted.load(Ordering::SeqCst);
                if running.is_none() && ready.len() > attempted && !stopping {
                    attempted = ready.len();
                    let expectation = ready.clone();
                    let pass = pass_name(expectation.keys());
                    let mirror = to_mirror.take();
                    if pass != ALL_TARGETS {
                        self.lay_out(
                            &[
                                (pass.as_str(), "combine"),
                                (pass.as_str(), "publish"),
                                (pass.as_str(), "verify"),
                            ],
                            seq,
                        )
                        .await?;
                        seq += 3;
                    }
                    let halted = &halted;
                    running = Some(
                        async move {
                            if let Some(bytes) = mirror {
                                match self.mirror(bytes).await {
                                    Ok(true) => {}
                                    Ok(false) => {
                                        halted.store(true, Ordering::SeqCst);
                                        return (Ok(Some("mirror did not succeed".into())), pass);
                                    }
                                    Err(error) => return (Err(error), pass),
                                }
                            }
                            (self.combine_and_verify(&pass, &expectation).await, pass)
                        }
                        .boxed(),
                    );
                }
                if running.is_none() && targets.is_empty() {
                    break;
                }
                tokio::select! {
                    Some(next) = targets.next(), if !targets.is_empty() => arrived.push(next),
                    (outcome, pass) = async { running.as_mut().expect("guarded").await }, if running.is_some() => {
                        running = None;
                        match outcome {
                            Ok(stop) => {
                                let verified = stop.is_none();
                                pass_stop = stop.map(|stop| {
                                    if pass == ALL_TARGETS { stop } else { format!("{pass}: {stop}") }
                                });
                                if pass != ALL_TARGETS {
                                    self.report_progress(verified && !announced).await?;
                                    announced |= verified;
                                }
                            }
                            Err(error) => {
                                halted.store(true, Ordering::SeqCst);
                                broken.get_or_insert(error);
                            }
                        }
                    }
                }
            }
            for (triple, outcome) in arrived {
                match outcome {
                    Ok(outcome) if outcome.published => {
                        ready.insert(triple, outcome.assets);
                    }
                    Ok(_) => unpublished.push(label_of(triple)),
                    Err(error) => {
                        halted.store(true, Ordering::SeqCst);
                        broken.get_or_insert(error);
                    }
                }
            }
        }
        if let Some(error) = broken {
            return Err(error);
        }
        unpublished.sort_unstable();
        let mut stops: Vec<String> = pass_stop.into_iter().collect();
        if !unpublished.is_empty() {
            stops.push(format!("{} did not publish", unpublished.join(" and ")));
        }
        Ok((!stops.is_empty()).then(|| stops.join("; ")))
    }

    async fn report_progress(&self, announce: bool) -> Result<(), String> {
        if self.actor.interrupted.load(Ordering::SeqCst) {
            return Ok(());
        }
        let state = platforms_summary(&self.recorded_legs().await?);
        ledger::record_progress(
            &self.actor.db,
            &self.publication.id,
            &format!("Cairn {} so far: {state}", self.version()),
        )
        .await
        .map_err(|error| error.to_string())?;
        if announce {
            self.effects
                .notify(
                    format!(
                        "Cairn {} is public on its first platforms: {state}: {}",
                        self.version(),
                        self.uri()
                    ),
                    DeliveryUrgency::Passive,
                    self.notice_key("partial"),
                )
                .await;
        }
        Ok(())
    }

    async fn mirror(&self, tag_bytes: Vec<u8>) -> Result<bool, String> {
        let (mirror, _) = self
            .place(
                ALL_TARGETS,
                "mirror",
                &[],
                mirror_command(
                    &format!("v{}", self.version()),
                    self.commit,
                    &self.command("mirror", None),
                ),
                SHORT_TIMEOUT_MS,
                vec![(
                    "CAIRN_RELEASE_TAG_B64".into(),
                    base64::Engine::encode(&base64::engine::general_purpose::STANDARD, tag_bytes),
                )],
            )
            .await?;
        Ok(mirror[0] == LegVerdict::Succeeded)
    }

    async fn combine_and_verify<A: serde::Serialize>(
        &self,
        pass: &str,
        expectation: &BTreeMap<&str, A>,
    ) -> Result<Option<String>, String> {
        let expectation = serde_json::to_string(expectation).map_err(|error| error.to_string())?;
        let (combined, _) = self
            .place(
                pass,
                "combine",
                &["publish"],
                self.pass_command("combine", pass),
                SHORT_TIMEOUT_MS,
                vec![(EXPECT_ENV.into(), expectation)],
            )
            .await?;
        if combined
            .iter()
            .any(|verdict| *verdict != LegVerdict::Succeeded)
        {
            settle_leg(
                self.actor,
                self.publication,
                pass,
                "verify",
                &LegVerdict::Deferred("deferred: the release was not published".into()),
            )
            .await?;
            return Ok(Some("the release was not published".into()));
        }
        self.verify(pass).await
    }

    fn pass_command(&self, leg: &str, pass: &str) -> String {
        let command = self.command(leg, None);
        if pass == ALL_TARGETS {
            command
        } else {
            format!("{command} --pass {pass}")
        }
    }

    fn command(&self, leg: &str, target: Option<&str>) -> String {
        let mut command = format!(
            "bun {LEG_SCRIPT} {leg} --version {} --commit {} --publication {}",
            self.version(),
            self.commit,
            self.publication.id
        );
        if let Some(target) = target {
            command.push_str(&format!(" --target {target}"));
        }
        if self.rehearsal() && matches!(leg, "plan" | "build") {
            command.push_str(" --shadow");
        }
        if self.dev() {
            command.push_str(" --channel dev");
        }
        command
    }

    async fn place(
        &self,
        target: &str,
        leg: &'static str,
        phases: &'static [&'static str],
        command: String,
        timeout_ms: u64,
        env: Vec<(String, String)>,
    ) -> Result<(Vec<LegVerdict>, Vec<Value>), String> {
        let machine = FLEET_TARGETS
            .iter()
            .map(|fleet| fleet.spec)
            .find(|spec| spec.triple == target)
            .unwrap_or(RELEASE_MACHINE);
        let (verdicts, documents) = self
            .place_on(target, leg, phases, command, machine, timeout_ms, env)
            .await?;
        let legs = std::iter::once(leg).chain(phases.iter().copied());
        if let Some((leg, verdict)) = legs
            .zip(&verdicts)
            .find(|(_, verdict)| **verdict != LegVerdict::Succeeded)
        {
            self.note(target, leg, verdict).await;
        }
        Ok((verdicts, documents))
    }

    #[allow(clippy::too_many_arguments)]
    async fn place_on(
        &self,
        target: &str,
        leg: &'static str,
        phases: &'static [&'static str],
        command: String,
        machine: TargetSpec,
        timeout_ms: u64,
        env: Vec<(String, String)>,
    ) -> Result<(Vec<LegVerdict>, Vec<Value>), String> {
        self.place_probe(
            target, leg, phases, command, machine, timeout_ms, env, false,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn place_probe(
        &self,
        target: &str,
        leg: &'static str,
        phases: &'static [&'static str],
        command: String,
        machine: TargetSpec,
        timeout_ms: u64,
        env: Vec<(String, String)>,
        poll: bool,
    ) -> Result<(Vec<LegVerdict>, Vec<Value>), String> {
        let builders = self
            .actor
            .builders(&self.publication.id, machine, CUSTODY)
            .await;
        if builders.eligible.is_empty() {
            let verdict = plan_deferral(target, machine, &builders);
            let mut verdicts = Vec::new();
            for leg in std::iter::once(leg).chain(phases.iter().copied()) {
                settle_leg(self.actor, self.publication, target, leg, &verdict).await?;
                verdicts.push(verdict.clone());
            }
            return Ok((verdicts, Vec::new()));
        }
        let (ending, documents) = place_leg(
            self.actor,
            self.context,
            self.publication,
            self.commit,
            LegSpec {
                target: target.into(),
                leg,
                command,
                priority: leg_priority(&self.publication.trigger, &self.publication.mode, target),
                env,
                os: machine.os,
                required_toolchains: vec!["rust".into()],
                avoid: builders.avoid,
                timeout_ms,
                custody: Some(CUSTODY),
                then: None,
                phases,
                poll,
            },
        )
        .await?;
        let verdicts = if phases.is_empty() {
            vec![ending.verdict]
        } else {
            ending.phases
        };
        Ok((verdicts, documents))
    }

    async fn note(&self, target: &str, leg: &str, verdict: &LegVerdict) {
        if *verdict == LegVerdict::Succeeded || self.actor.interrupted.load(Ordering::SeqCst) {
            return;
        }
        let log = cairn_uri::build_project_publication_leg_log_uri(
            &self.actor.project_key,
            &self.publication.id,
            target,
            leg,
        );
        let what = if self.rehearsal() {
            "rehearsal"
        } else {
            "release"
        };
        // WHY: The tag already stands; retrying polls the release, but does not trigger another GitHub build.
        let retry = if target == WINDOWS {
            format!(
                "\nTo retry: rerun the Windows GitHub job for v{0} (it uploads to the release; a complete set of assets supersedes its failure marker), then accept `release` for {0}.",
                self.version()
            )
        } else {
            String::new()
        };
        self.effects
            .notify(
                format!(
                    "Cairn {} {what}: {target} {leg} {}: {}\nLog: {log}\nRelease: {}{retry}",
                    self.version(),
                    verdict.state(),
                    verdict.reason().unwrap_or_default(),
                    self.uri()
                ),
                DeliveryUrgency::Queue,
                self.notice_key(&format!("{target}:{leg}:{}", verdict.state())),
            )
            .await;
    }

    // WHY: Tagging needs the orchestrator host's origin credential, not a publisher secret.
    async fn tag(&self, for_mirror: bool) -> Result<Option<Vec<u8>>, String> {
        let log_ref = cairn_uri::build_project_publication_leg_log_uri(
            &self.actor.project_key,
            &self.publication.id,
            ALL_TARGETS,
            "tag",
        );
        let started_at = now_ms();
        ledger::update_leg(
            &self.actor.db,
            &self.publication.id,
            ALL_TARGETS,
            "tag",
            LegUpdate {
                state: Some("running".into()),
                started_at: Some(started_at),
                log_ref: Some(log_ref),
                ..LegUpdate::default()
            },
        )
        .await
        .map_err(|error| error.to_string())?;
        let tag = format!("v{}", self.version());
        let (verdict, line, bytes) = match self
            .effects
            .tag(tag.clone(), self.commit.to_string(), for_mirror)
            .await
        {
            Ok((cairn_core_base::jj::ReleaseTag::Pushed, bytes)) => (
                LegVerdict::Succeeded,
                format!("pushed {tag} at {} to origin", self.commit),
                Some(bytes),
            ),
            Ok((cairn_core_base::jj::ReleaseTag::AlreadyThere, bytes)) => (
                LegVerdict::Succeeded,
                format!("origin already holds {tag} at {}", self.commit),
                Some(bytes),
            ),
            Err(error) => (LegVerdict::Failed(error.clone()), error, None),
        };
        let log = leg_log_path(
            &self.actor.config_dir,
            &self.publication.id,
            ALL_TARGETS,
            "tag",
        );
        let text = format!(
            "{}{line}\n{}",
            progress::CAIRN_LINE,
            ending_line("tag", &verdict)
        );
        if let Err(error) = tokio::fs::write(&log, text).await {
            log::warn!(
                "publication {}: could not write the tag log: {error}",
                self.publication.id
            );
        }
        settle_leg(self.actor, self.publication, ALL_TARGETS, "tag", &verdict).await?;
        self.note(ALL_TARGETS, "tag", &verdict).await;
        Ok(bytes)
    }

    async fn fleet_target(
        &self,
        target: &FleetTarget,
        carried: &[Carried],
    ) -> Result<TargetOutcome, String> {
        let triple = target.spec.triple;
        if let Some(carried) = carried.iter().find(|carried| carried.target == triple) {
            self.carry(carried).await?;
            return Ok(TargetOutcome {
                published: true,
                assets: carried.assets.clone(),
            });
        }
        let phases = if self.rehearsal() {
            target.shadow_phases
        } else {
            target.phases
        };
        let (verdicts, documents) = self
            .place(
                triple,
                phases[0],
                &phases[1..],
                self.command("build", Some(triple)),
                BUILD_TIMEOUT_MS,
                Vec::new(),
            )
            .await?;
        let last = phases[phases.len() - 1];
        Ok(TargetOutcome {
            published: verdicts
                .iter()
                .all(|verdict| *verdict == LegVerdict::Succeeded),
            assets: assets_of(&target_documents(&documents, triple, last)).unwrap_or_default(),
        })
    }

    async fn carry(&self, carried: &Carried) -> Result<(), String> {
        let target = carried.target.as_str();
        let log = leg_log_path(
            &self.actor.config_dir,
            &self.publication.id,
            target,
            "publish",
        );
        let text = format!(
            "{}carried from {}, which already holds these assets at this commit\n",
            progress::CAIRN_LINE,
            carried.from
        );
        if let Err(error) = tokio::fs::write(&log, text).await {
            log::warn!(
                "publication {}: could not write the carried log: {error}",
                self.publication.id
            );
        }
        let now = now_ms();
        ledger::update_leg(
            &self.actor.db,
            &self.publication.id,
            target,
            "publish",
            LegUpdate {
                state: Some("succeeded".into()),
                started_at: Some(now),
                ended_at: Some(now),
                assets: Some(carried.assets.clone()),
                artifact_location: carried.artifact_location.clone(),
                log_ref: Some(cairn_uri::build_project_publication_leg_log_uri(
                    &self.actor.project_key,
                    &self.publication.id,
                    target,
                    "publish",
                )),
                ..LegUpdate::default()
            },
        )
        .await
        .map_err(|error| error.to_string())
    }

    async fn windows(&self, halted: &AtomicBool) -> Result<TargetOutcome, String> {
        let started = tokio::time::Instant::now();
        loop {
            let (verdicts, documents) = self
                .place_probe(
                    WINDOWS,
                    "build",
                    &[],
                    format!(
                        "bun {LEG_SCRIPT} windows-status --version {} --commit {} --publication {} --target {WINDOWS}",
                        self.version(),
                        self.commit,
                        self.publication.id
                    ),
                    RELEASE_MACHINE,
                    SHORT_TIMEOUT_MS,
                    Vec::new(),
                    true,
                )
                .await?;
            let verdict = verdicts.into_iter().next().unwrap_or(LegVerdict::Succeeded);
            let probed = !documents.is_empty();
            let waiting = matches!(verdict, LegVerdict::Deferred(_)) && probed;
            let interrupted = self.actor.interrupted.load(Ordering::SeqCst);
            let stopped = halted.load(Ordering::SeqCst);
            if waiting && !interrupted && !stopped && started.elapsed() < self.windows_bound {
                tokio::time::sleep(self.windows_poll).await;
                continue;
            }
            let verdict = match verdict {
                LegVerdict::Deferred(reason) if waiting && !interrupted => {
                    let bounded = LegVerdict::Deferred(if stopped {
                        format!("deferred: the release stopped before Windows finished: {reason}")
                    } else {
                        format!(
                            "deferred: the Windows GitHub job did not finish within {} minutes: {reason}",
                            self.windows_bound.as_secs() / 60
                        )
                    });
                    settle_leg(self.actor, self.publication, WINDOWS, "build", &bounded).await?;
                    bounded
                }
                verdict => verdict,
            };
            if !stopped {
                self.note(WINDOWS, "build", &verdict).await;
            }
            return Ok(TargetOutcome {
                published: verdict == LegVerdict::Succeeded,
                assets: assets_of(&target_documents(&documents, WINDOWS, "build"))
                    .unwrap_or_default(),
            });
        }
    }
}

// WHY: The names must match `EXPECT_ENV` in `scripts/desktop-release-leg.ts`.
const EXPECT_ENV: &str = "CAIRN_DESKTOP_EXPECT";

fn target_documents(documents: &[Value], target: &str, leg: &str) -> Vec<Value> {
    documents
        .iter()
        .filter(|document| document["leg"] == leg && document["target"] == target)
        .cloned()
        .collect()
}

fn document_verdict(document: &Value) -> LegVerdict {
    let field = |key: &str| document[key].as_str().map(str::to_string);
    if let Some(error) = field("error") {
        LegVerdict::Failed(error)
    } else if let Some(refused) = field("refused") {
        LegVerdict::Refused(refused)
    } else if let Some(deferred) = field("deferred") {
        LegVerdict::Deferred(deferred)
    } else {
        LegVerdict::Succeeded
    }
}

pub(super) fn phase_verdicts(
    result: &Result<CheckExecResult, CheckExecutionFailure>,
    target: &str,
    documents: &[Value],
    legs: &[&str],
) -> Vec<LegVerdict> {
    let mut verdicts: Vec<LegVerdict> = Vec::new();
    for (index, leg) in legs.iter().enumerate() {
        if verdicts
            .last()
            .is_some_and(|previous| *previous != LegVerdict::Succeeded)
        {
            verdicts.push(LegVerdict::Deferred(format!(
                "deferred: {} did not succeed",
                legs[index - 1]
            )));
            continue;
        }
        let document = documents
            .iter()
            .rev()
            .find(|document| document["leg"] == *leg && document["target"] == target);
        verdicts.push(match document {
            Some(document) => document_verdict(document),
            None => match result {
                Ok(ran) => match plan::completed_verdict(ran, &[]) {
                    LegVerdict::Succeeded => LegVerdict::Failed(format!(
                        "the batch ended without the {leg} leg's result"
                    )),
                    verdict => verdict,
                },
                Err(failure) => plan::failure_verdict(target, failure),
            },
        });
    }
    verdicts
}

// WHY: The release actor validates the tag and commit before they reach shell interpolation.
fn mirror_command(tag: &str, commit: &str, command: &str) -> String {
    format!(
        r#"oid=$(bun -e '
const encoded = process.env.CAIRN_RELEASE_TAG_B64;
if (!encoded) throw new Error("missing release tag payload");
const bytes = Buffer.from(encoded, "base64");
if (bytes.toString("base64") !== encoded) throw new Error("invalid release tag payload");
const tag = Bun.spawnSync(["git", "mktag"], {{ stdin: bytes, stderr: "inherit" }});
if (tag.exitCode !== 0) process.exit(1);
process.stdout.write(tag.stdout);
') &&
peeled=$(git rev-parse --verify "$oid^{{}}") &&
{{ test "$peeled" = '{commit}' || {{ echo 'release tag does not peel to {commit}' >&2; exit 1; }}; }} &&
git update-ref 'refs/tags/{tag}' "$oid" &&
{command}"#
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn mirror_tag_prefix_replays_exact_bytes_before_running_the_script() {
        use base64::{engine::general_purpose::STANDARD, Engine};

        let source = tempfile::tempdir().unwrap();
        let cell = tempfile::tempdir().unwrap();
        let git = |dir: &std::path::Path, args: &[&str]| {
            let output = cairn_platform::env::git()
                .current_dir(dir)
                .args(args)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{args:?}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            output.stdout
        };
        let git_text = |dir: &std::path::Path, args: &[&str]| {
            String::from_utf8(git(dir, args)).unwrap().trim().to_owned()
        };
        let src = source.path();
        git(src, &["init", "-q", "-b", "main"]);
        git(
            src,
            &[
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.invalid",
                "commit",
                "--allow-empty",
                "-qm",
                "release",
            ],
        );
        let commit = git_text(src, &["rev-parse", "HEAD"]);
        git(cell.path(), &["init", "-q", "-b", "main"]);
        git(
            cell.path(),
            &["fetch", "--no-tags", src.to_str().unwrap(), "HEAD"],
        );
        assert!(git(cell.path(), &["remote"]).is_empty());
        let tag = "v1.2.3";
        let full = "refs/tags/v1.2.3";
        git(
            src,
            &[
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.invalid",
                "tag",
                "-a",
                tag,
                "-m",
                "Release\n\nNotes",
            ],
        );
        let oid = git_text(src, &["rev-parse", full]);
        let payload = STANDARD.encode(git(src, &["cat-file", "tag", &oid]));
        let run = |payload: &str, pinned: &str| {
            std::process::Command::new("/bin/sh")
                .current_dir(cell.path())
                .env("CAIRN_RELEASE_TAG_B64", payload)
                .args(["-c", &mirror_command(tag, pinned, "touch published")])
                .output()
                .unwrap()
        };
        for result in [run("invalid!", &commit), run(&payload, &"0".repeat(40))] {
            assert!(!result.status.success());
            assert!(!cell.path().join("published").exists());
            assert!(git(cell.path(), &["tag", "--list"]).is_empty());
        }
        let result = run(&payload, &commit);
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        assert!(cell.path().join("published").exists());
        assert_eq!(git_text(cell.path(), &["rev-parse", full]), oid);
        assert_eq!(
            git_text(cell.path(), &["rev-parse", &format!("{full}^{{}}")]),
            commit
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_replayed_notice_is_delivered_once() {
        let db = cairn_core_base::storage::migrated_test_db("desktop-release-notice").await;
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'default', 'Cairn', 'cairn', '/tmp/prj', 1, 1);
             INSERT INTO threads (id, project_id, name, status, created_at, updated_at)
               VALUES ('t-devops', 'p', 'devops', 'active', 1, 1);",
        )
        .await
        .unwrap();
        let orch =
            cairn_core::internal::orchestrator::attention_delivery::testing::test_orchestrator(db);
        let key = "desktop-release:act-1:aarch64-apple-darwin:sign:failed";
        for _ in 0..2 {
            deliver_notice(
                &orch,
                "p",
                "cairn://p/cairn/t/devops",
                "Cairn 1.2.3 release: aarch64-apple-darwin sign failed",
                DeliveryUrgency::Queue,
                key,
            )
            .await
            .unwrap();
        }
        let delivered = orch
            .db
            .local
            .query_opt(
                "SELECT COUNT(*) FROM messages WHERE id = ?1",
                (cairn_core::messages::delivery::system_direct_once_message_id(key),),
                |row| row.i64(0),
            )
            .await
            .unwrap();
        assert_eq!(delivered, Some(1));
    }

    #[test]
    fn only_the_light_legs_of_a_live_accepted_release_are_interactive() {
        for target in [ALL_TARGETS, WINDOWS] {
            assert_eq!(
                leg_priority("accepted", "live", target),
                CellPriority::AgentInteractive,
                "{target}"
            );
        }
        for (trigger, mode, target) in [
            ("accepted", "live", "aarch64-apple-darwin"),
            ("accepted", "live", "x86_64-unknown-linux-gnu"),
            ("accepted", "shadow", ALL_TARGETS),
            ("accepted", "shadow", "aarch64-apple-darwin"),
            ("merge", "live", ALL_TARGETS),
            ("manual", "live", ALL_TARGETS),
            ("heartbeat", "live", WINDOWS),
        ] {
            assert_eq!(
                leg_priority(trigger, mode, target),
                CellPriority::ReviewCheck,
                "{trigger} {mode} {target}"
            );
        }
    }

    fn settings(targets: &[(&str, DesktopBuilder)]) -> DesktopPublishSettings {
        DesktopPublishSettings {
            targets: targets
                .iter()
                .map(|(triple, builder)| (triple.to_string(), *builder))
                .collect(),
            notify: None,
        }
    }

    #[test]
    fn a_notify_only_publish_desktop_gives_a_rehearsal_its_recipient_and_no_release() {
        let (settings, _) = cairn_core::config::project_settings::parse_project_settings(
            "publish:\n  desktop:\n    notify: cairn://p/cairn/t/devops\n",
        )
        .unwrap();
        let desktop = settings.publish.and_then(|publish| publish.desktop);
        let refusal = validate_settings(desktop.as_ref()).unwrap_err();
        assert!(refusal.contains("no desktop targets declared"), "{refusal}");
        assert_eq!(
            notify_of(desktop.as_ref()).as_deref(),
            Some("cairn://p/cairn/t/devops")
        );
        assert_eq!(notify_of(None), None);
    }

    #[test]
    fn a_darwin_only_declaration_starts_dev_and_not_stable() {
        use DesktopBuilder::{Fleet, GithubActions};
        let darwin_only = settings(&[("aarch64-apple-darwin", Fleet)]);
        validate_settings_for(Some(&darwin_only), "dev").unwrap();
        let refusal = validate_settings_for(Some(&darwin_only), "stable").unwrap_err();
        assert!(refusal.contains("lacks"), "{refusal}");
        for refused in [
            None,
            Some(settings(&[])),
            Some(settings(&[("x86_64-unknown-linux-gnu", Fleet)])),
            Some(settings(&[("aarch64-apple-darwin", GithubActions)])),
        ] {
            assert!(validate_settings_for(refused.as_ref(), "dev").is_err());
        }
    }

    #[test]
    fn publish_desktop_names_every_target_and_builds_windows_in_github_until_cairn_7055() {
        use DesktopBuilder::{Fleet, GithubActions};
        let step_one = settings(&[
            ("aarch64-apple-darwin", Fleet),
            ("x86_64-unknown-linux-gnu", Fleet),
            (WINDOWS, GithubActions),
        ]);
        validate_settings(Some(&step_one)).unwrap();
        let cases = [
            (None, "no desktop targets declared"),
            (Some(settings(&[])), "no desktop targets declared"),
            (
                Some(settings(&[
                    ("aarch64-apple-darwin", Fleet),
                    (WINDOWS, GithubActions),
                ])),
                "lacks x86_64-unknown-linux-gnu",
            ),
            (
                Some(settings(&[
                    ("aarch64-apple-darwin", Fleet),
                    ("x86_64-unknown-linux-gnu", Fleet),
                    (WINDOWS, Fleet),
                ])),
                "cairn/7055",
            ),
            (
                Some(settings(&[
                    ("aarch64-apple-darwin", GithubActions),
                    ("x86_64-unknown-linux-gnu", Fleet),
                    (WINDOWS, GithubActions),
                ])),
                "only x86_64-pc-windows-msvc builds in GitHub Actions",
            ),
            (
                Some(settings(&[("mips-unknown-linux-gnu", Fleet)])),
                "unknown target",
            ),
        ];
        for (declared, refusal) in cases {
            let error = validate_settings(declared.as_ref()).unwrap_err();
            assert!(error.contains(refusal), "{error}");
        }
    }
}
