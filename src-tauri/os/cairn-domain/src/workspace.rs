//! Workspace and settings types.

use serde::{Deserialize, Deserializer, Serialize};

use cairn_common::logging::LogLevel;

use super::common::{MergeType, Model, ThinkingDisplayMode, TranscriptDensity, TranscriptTextSize};

/// How agent replies to the special `to: "external"` target are handled.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ExternalReplyMode {
    /// Persist the reply to the issue message stream and wake `cairn watch` callers.
    Watchers,
    /// Accept the target but do not persist or wake.
    Disabled,
}

/// Independent actions admitted from an allowlisted channel sender.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelInboundCapabilities {
    pub permissions: bool,
    pub answers: bool,
    pub free_text: bool,
}

impl Default for ChannelInboundCapabilities {
    fn default() -> Self {
        Self {
            permissions: true,
            answers: true,
            free_text: false,
        }
    }
}

fn legacy_open_capabilities() -> ChannelInboundCapabilities {
    ChannelInboundCapabilities {
        permissions: true,
        answers: true,
        free_text: true,
    }
}

impl<'de> Deserialize<'de> for ChannelInboundCapabilities {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Capabilities {
            permissions: bool,
            answers: bool,
            free_text: bool,
        }

        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Persisted {
            Legacy(String),
            Capabilities(Capabilities),
        }

        match Persisted::deserialize(deserializer)? {
            Persisted::Legacy(value) => match value.as_str() {
                "open" => Ok(legacy_open_capabilities()),
                "bounded" => Ok(Self::default()),
                "outbound_only" => Ok(Self {
                    permissions: false,
                    answers: false,
                    free_text: false,
                }),
                _ => Err(serde::de::Error::unknown_variant(
                    &value,
                    &["open", "bounded", "outbound_only"],
                )),
            },
            Persisted::Capabilities(value) => Ok(Self {
                permissions: value.permissions,
                answers: value.answers,
                free_text: value.free_text,
            }),
        }
    }
}

/// Discord delivery configuration. The bot token lives only in the operating-system keychain.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscordChannelConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub guild_id: String,
    #[serde(default)]
    pub allow_from: Vec<String>,
    #[serde(default = "legacy_open_capabilities", alias = "inboundPolicy")]
    pub inbound_capabilities: ChannelInboundCapabilities,
    #[serde(default)]
    pub route: MessageClassPolicy,
    /// The operator's one line on what this provider is for, which agents read
    /// on `cairn://channels` to choose where a message belongs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub purpose: Option<String>,
}

/// Telegram delivery configuration. The bot token is deliberately absent: it
/// is stored in the operating-system keychain under the Telegram credential.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TelegramChannelConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub chat_id: String,
    #[serde(default)]
    pub allow_from: Vec<String>,
    #[serde(default = "legacy_open_capabilities", alias = "inboundPolicy")]
    pub inbound_capabilities: ChannelInboundCapabilities,
    #[serde(default)]
    pub route: MessageClassPolicy,
    /// The operator's one line on what this provider is for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub purpose: Option<String>,
}

/// Custom deserializer for nullable optional fields in UpdateSettings.
/// Distinguishes between:
/// - Field missing from JSON → None (no update)
/// - Field present with null → Some(None) (clear/disable)
/// - Field present with value → Some(Some(v)) (set to v)
fn deserialize_optional_nullable<'de, D, T>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    // This is called only if the field is present in the JSON
    // If the field is missing, serde uses the default (None)
    let value: Option<T> = Option::deserialize(deserializer)?;
    Ok(Some(value))
}

/// The in-app channel: messages to the operator that stay in Cairn, at
/// `cairn://operator`. It is not a transport, so the operator's purpose line is
/// all there is to configure.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AppChannelConfig {
    /// The operator's one line on what the app channel is for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub purpose: Option<String>,
}

/// Workspace-owned delivery policy for external message channels.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelsConfig {
    /// The project whose oldest open thread takes unaddressed phone text that no
    /// reply-to and no recent operator message claims. Absent means the
    /// workspace's oldest project, resolved when the text arrives.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_project: Option<String>,
    /// The retired `defaultThread` (a thread or issue URI), read only so the
    /// settings loader can convert it once into `default_project`; never
    /// written back.
    #[serde(default, rename = "defaultThread", skip_serializing)]
    pub legacy_default_thread: Option<String>,
    #[serde(default)]
    pub app: AppChannelConfig,
    #[serde(default)]
    pub imessage: IMessageChannelConfig,
    #[serde(default)]
    pub telegram: TelegramChannelConfig,
    #[serde(default)]
    pub discord: DiscordChannelConfig,
}

/// iMessage delivery configuration. Empty addresses keep the provider
/// unconfigured even when `enabled` is true.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IMessageChannelConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub executor: Option<String>,
    #[serde(default)]
    pub to: String,
    #[serde(default)]
    pub allow_from: Vec<String>,
    #[serde(default = "legacy_open_capabilities", alias = "inboundPolicy")]
    pub inbound_capabilities: ChannelInboundCapabilities,
    #[serde(default)]
    pub route: MessageClassPolicy,
    /// The operator's one line on what this provider is for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub purpose: Option<String>,
}

impl Default for IMessageChannelConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            executor: None,
            to: String::new(),
            allow_from: Vec::new(),
            inbound_capabilities: ChannelInboundCapabilities::default(),
            route: MessageClassPolicy {
                question: true,
                permission: true,
                notify: false,
            },
            purpose: None,
        }
    }
}

/// Message classes eligible for delivery through a channel.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageClassPolicy {
    #[serde(default = "default_true")]
    pub question: bool,
    #[serde(default = "default_true")]
    pub permission: bool,
    #[serde(default = "default_true")]
    pub notify: bool,
}

/// The recipe an execution naming none starts when the workspace sets no
/// `defaultRecipe`: the pack's planned recipe (tenet 1526).
pub const SHIPPED_DEFAULT_RECIPE: &str = "build";

impl Settings {
    /// The recipe an execution naming none starts: the workspace's
    /// `defaultRecipe`, else [`SHIPPED_DEFAULT_RECIPE`]. Every reader of the
    /// default asks here, so a filing and a chooser's fallback cannot differ.
    pub fn default_recipe_id(&self) -> &str {
        self.default_recipe
            .as_deref()
            .unwrap_or(SHIPPED_DEFAULT_RECIPE)
    }
}

impl Default for MessageClassPolicy {
    fn default() -> Self {
        Self {
            question: true,
            permission: true,
            notify: true,
        }
    }
}

const fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[allow(dead_code)]
pub struct Workspace {
    pub id: String,
    pub name: String,
    pub system_prompt: String,
    pub branch_prefix: String,
    pub default_model: Model,
    pub created_at: i64,
    pub updated_at: i64,
}

/// Last subscription tier reported by a successful Antigravity session open.
/// This is provider metadata, never an account or an operator plan declaration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgySubscriptionTier {
    pub id: String,
    pub name: String,
    pub observed_at: i64,
}

/// OpenRouter provider-routing controls. OpenRouter is the only backend with a
/// routing concept, so this is a single typed object rather than a backend-keyed
/// map. Defaults leave OpenRouter's normal routing untouched.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenRouterRouting {
    /// Restrict routing to zero-data-retention provider endpoints (`provider.zdr`).
    /// Strictly opt-in: when false, no `zdr` field is sent.
    #[serde(default)]
    pub zero_data_retention: bool,
    /// Routing sort preference → `provider.sort`. None = OpenRouter's default
    /// (price-weighted load balancing); field is omitted when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sort: Option<OpenRouterSort>,
}

/// Routing sort preference for `provider.sort`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OpenRouterSort {
    Price,
    Throughput,
    Latency,
}

/// Settings DTO for API responses
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Settings {
    /// Opaque hash of the workspace settings document read with this snapshot.
    #[serde(default)]
    pub revision: String,
    /// Pools, the capability ladder, and the default allotment. `None` until
    /// the one-time conversion from the tier grid has written it.
    #[serde(default)]
    pub models: Option<crate::allotment::ModelsConfig>,
    /// The providers this workspace has installed, in catalog order.
    ///
    /// Distinct from *supported* (what Cairn ships), *configured* (a credential
    /// exists), and *runnable* (it can serve a request now). Only these get
    /// tabs, model discovery, picker presence, warnings, and routing
    /// participation; an enabled provider stays present while unauthenticated
    /// or unhealthy. Removing one drops its ladder entries and set-pool
    /// members.
    #[serde(default)]
    pub enabled_providers: Vec<String>,
    /// The pool or `provider/model` a decision node that names no `models` is
    /// answered from. `None` leaves the choice to the catalog's best decision
    /// offer.
    #[serde(default)]
    pub decision_model: Option<String>,
    /// The image model a request naming none is drawn by. Doors take an
    /// explicit model, so a caller's omission resolves here first; `None`
    /// refuses such a request rather than letting the catalog choose.
    #[serde(default)]
    pub image_model: Option<String>,
    /// The speech model a request naming none is spoken by, resolved the
    /// same way as `image_model`.
    #[serde(default)]
    pub speech_model: Option<String>,
    /// The model the workspace embeds with, as `provider/model`. `None` is
    /// the Cairn gateway's Cohere Embed v4. Unlike the image and speech
    /// defaults this is a vector space, not a fallback: changing it re-embeds
    /// history.
    #[serde(default)]
    pub embedding_model: Option<String>,
    /// The recipe an execution that names none starts, until a measured
    /// chooser decides instead. `None` means the pack's planned recipe
    /// ([`Settings::default_recipe_id`]). Checked for id syntax when written and
    /// for existence when used, since a project recipe is invisible at
    /// workspace scope.
    #[serde(default)]
    pub default_recipe: Option<String>,

    pub system_prompt: String,
    pub max_thinking_tokens: Option<i32>,
    pub merge_type: MergeType,
    /// Always true — setting removed, kept for serialization compat.
    pub auto_start_jobs: bool,
    pub orphan_cleanup_days: i32,
    /// Days before stale Cargo target artifacts in project repo checkouts are swept. 0 disables it.
    pub repo_target_sweep_days: i32,
    /// Whether agent bug reports are enabled (default: true)
    pub bug_reports: bool,
    /// Thinking block display mode in chat transcripts
    pub thinking_display_mode: ThinkingDisplayMode,
    /// Base text scale for transcript markdown.
    pub transcript_text_size: TranscriptTextSize,
    /// Vertical rhythm preset for transcript markdown.
    pub transcript_density: TranscriptDensity,
    /// Seats in this runner's ordered queue; only active work holds one
    /// (minimum 1).
    pub max_concurrent_executions: i32,
    /// Paced executions this runner may start above the queue's seats while
    /// their subscription account is behind pace on its weekly window. Zero
    /// starts none; work already paced drains.
    #[serde(default = "default_max_paced_executions")]
    pub max_paced_executions: i32,
    /// Fraction of the model's context window at which a WARM thread session
    /// rebuilds itself. A rebuild costs the thread its own reasoning and its
    /// sense of continuity, which no byte saving offsets, so while the cache is
    /// live it is done only because the window is running out — never because it
    /// would be cheaper.
    pub thread_compact_threshold: f64,
    /// Approximate token budget for thread seed context below its intent and
    /// journal.
    pub seed_budget_tokens: i32,
    /// Number of recent era summaries rendered into a thread seed.
    pub seed_eras: i32,
    /// Behavior for replies to the documented `to: "external"` target.
    pub external_replies: ExternalReplyMode,
    /// File-log verbosity level (default `standard`; `verbose` opts into full
    /// debug + profiler logging). Takes effect on the next app start.
    pub log_level: LogLevel,
    /// Number of days to retain daily JSONL logs (minimum one).
    pub log_retention_days: u64,
    /// Which published desktop builds this install is offered.
    #[serde(default)]
    pub updates: cairn_common::update_channel::UpdatesSettings,
    /// OpenRouter provider-routing controls (ZDR + sort). Default = OpenRouter's
    /// normal routing.
    #[serde(default)]
    pub openrouter_routing: OpenRouterRouting,
    /// Read-only provider-reported Antigravity tier, not writable through UpdateSettings.
    #[serde(default)]
    pub agy_subscription_tier: Option<AgySubscriptionTier>,
    #[serde(default)]
    pub agy_plan_choice: Option<String>,
    /// Route tier-based ephemeral calls through OpenRouter's in-process HTTP loop
    /// instead of the native backend (Claude/Codex CLI). Opt-in, default false:
    /// it moves billing from a CLI subscription to OpenRouter API credit, so it
    /// must be a deliberate user choice. Only tier-based calls are re-routed; a
    /// call pinned to a concrete native model stays native.
    #[serde(default, rename = "routeCallsViaOpenRouter")]
    pub route_calls_via_openrouter: bool,
    /// Explicit operator ceiling on resident dedicated backend processes for
    /// ordinary private-workspace sessions. Absent by default: the lane is then
    /// bounded only by measured host memory, the same reserve the warm GC keeps.
    #[serde(default)]
    pub private_dedicated_process_capacity: Option<u32>,
    /// Workspace-owned external delivery policy.
    #[serde(default)]
    pub channels: ChannelsConfig,
}

/// DTO for updating settings.
///
/// Also derives `Serialize` and `Default` so the `cairn://settings` allowlist
/// (`PREF_KEYS`) can reflect this DTO's URI-writable field names in a drift-guard
/// test: serializing `UpdateSettings::default()` enumerates the camelCase keys a
/// settings patch must accept. See `resources/mutations/settings.rs`.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateSettings {
    /// Refuse the entire update if the workspace document no longer matches.
    pub expected_revision: Option<String>,
    /// Replace the pools, ladder and default allotment. Refused when it does
    /// not validate (an unknown pool in `defaultModels`, a ladder entry in a
    /// band that is not a band pool).
    pub models: Option<crate::allotment::ModelsConfig>,
    /// Replace the installed-provider set (adding or removing providers).
    /// Rejected when it would leave call routing pointing at a provider the
    /// workspace no longer has.
    pub enabled_providers: Option<Vec<String>>,
    /// Set the workspace decision default; `null` or blank returns the choice
    /// to the catalog.
    #[serde(default, deserialize_with = "deserialize_optional_nullable")]
    pub decision_model: Option<Option<String>>,
    /// Set the workspace image default; `null` or blank clears it.
    #[serde(default, deserialize_with = "deserialize_optional_nullable")]
    pub image_model: Option<Option<String>>,
    /// Set the workspace speech default; `null` or blank clears it.
    #[serde(default, deserialize_with = "deserialize_optional_nullable")]
    pub speech_model: Option<Option<String>>,
    /// Set the workspace embedding model; `null` or blank returns it to the
    /// Cairn gateway's Cohere Embed v4.
    #[serde(default, deserialize_with = "deserialize_optional_nullable")]
    pub embedding_model: Option<Option<String>>,
    /// Set the recipe an unnamed start uses; `null` or blank clears it, and
    /// such a start is then refused.
    #[serde(default, deserialize_with = "deserialize_optional_nullable")]
    pub default_recipe: Option<Option<String>>,

    /// Deprecated - system_prompt is no longer used
    #[allow(dead_code)]
    pub system_prompt: Option<String>,
    #[serde(default, deserialize_with = "deserialize_optional_nullable")]
    pub max_thinking_tokens: Option<Option<i32>>,
    pub merge_type: Option<MergeType>,
    /// Deprecated — auto_start_jobs is always true. Kept for deserialization compat.
    #[allow(dead_code)]
    pub auto_start_jobs: Option<bool>,
    pub orphan_cleanup_days: Option<i32>,
    /// Days before stale Cargo target artifacts in project repo checkouts are swept. 0 disables it.
    pub repo_target_sweep_days: Option<i32>,
    /// Whether agent bug reports are enabled
    pub bug_reports: Option<bool>,
    /// Thinking block display mode in chat transcripts
    pub thinking_display_mode: Option<ThinkingDisplayMode>,
    /// Base text scale for transcript markdown.
    pub transcript_text_size: Option<TranscriptTextSize>,
    /// Vertical rhythm preset for transcript markdown.
    pub transcript_density: Option<TranscriptDensity>,
    /// Executions in progress across this runner's fleet before new starts hold.
    pub max_concurrent_executions: Option<i32>,
    /// Paced executions above the seats (minimum 0, which starts none).
    pub max_paced_executions: Option<i32>,
    /// Fraction of the model's context window at which any session, thread or
    /// node, rebuilds from a seed at its next turn.
    pub thread_compact_threshold: Option<f64>,
    /// Approximate token budget for thread seed context below its intent and
    /// journal.
    pub seed_budget_tokens: Option<i32>,
    /// Number of recent era summaries rendered into a thread seed.
    pub seed_eras: Option<i32>,
    /// Behavior for replies to the documented `to: "external"` target.
    pub external_replies: Option<ExternalReplyMode>,
    /// File-log verbosity level.
    pub log_level: Option<LogLevel>,
    /// Number of days to retain daily JSONL logs.
    pub log_retention_days: Option<u64>,
    /// The desktop update channel.
    pub updates: Option<cairn_common::update_channel::UpdatesSettings>,
    /// OpenRouter provider-routing controls (replaces the whole object).
    pub openrouter_routing: Option<OpenRouterRouting>,
    /// Disambiguate a provider-reported Ultra tier; null clears the choice.
    #[serde(default, deserialize_with = "deserialize_optional_nullable")]
    pub agy_plan_choice: Option<Option<String>>,
    /// Opt-in: route tier-based ephemeral calls through OpenRouter's in-process
    /// loop instead of the native backend. Default false.
    #[serde(rename = "routeCallsViaOpenRouter")]
    pub route_calls_via_openrouter: Option<bool>,
    /// Set the private-session process ceiling; `0` clears it.
    pub private_dedicated_process_capacity: Option<u32>,
    /// Replace the workspace external delivery policy.
    pub channels: Option<ChannelsConfig>,
}

/// How many paced executions a runner starts above its seats when its
/// settings name none.
pub const DEFAULT_MAX_PACED_EXECUTIONS: i32 = 3;

fn default_max_paced_executions() -> i32 {
    DEFAULT_MAX_PACED_EXECUTIONS
}
