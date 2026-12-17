use serde::{Deserialize, Deserializer, Serialize};

use cairn_common::logging::LogLevel;

use super::common::{MergeType, Model, ThinkingDisplayMode, TranscriptDensity, TranscriptTextSize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ExternalReplyMode {
    Watchers,
    Disabled,
}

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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub purpose: Option<String>,
}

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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub purpose: Option<String>,
}

fn deserialize_optional_nullable<'de, D, T>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    let value: Option<T> = Option::deserialize(deserializer)?;
    Ok(Some(value))
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AppChannelConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub purpose: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelsConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_project: Option<String>,
    // WHY: settings written before default_project carry defaultThread; it is read
    // once to convert and never written back.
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

pub const SHIPPED_DEFAULT_RECIPE: &str = "build";

impl Settings {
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
#[allow(
    dead_code,
    reason = "unused anywhere in the workspace; kept pending a removal decision"
)]
pub struct Workspace {
    pub id: String,
    pub name: String,
    pub system_prompt: String,
    pub branch_prefix: String,
    pub default_model: Model,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgySubscriptionTier {
    pub id: String,
    pub name: String,
    pub observed_at: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenRouterRouting {
    #[serde(default)]
    pub zero_data_retention: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sort: Option<OpenRouterSort>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OpenRouterSort {
    Price,
    Throughput,
    Latency,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Settings {
    #[serde(default)]
    pub revision: String,
    #[serde(default)]
    pub models: Option<crate::allotment::ModelsConfig>,
    #[serde(default)]
    pub enabled_providers: Vec<String>,
    #[serde(default)]
    pub decision_model: Option<String>,
    #[serde(default)]
    pub image_model: Option<String>,
    #[serde(default)]
    pub speech_model: Option<String>,
    #[serde(default)]
    pub embedding_model: Option<String>,
    #[serde(default)]
    pub default_recipe: Option<String>,

    pub system_prompt: String,
    pub max_thinking_tokens: Option<i32>,
    pub merge_type: MergeType,
    // WHY: always true; kept so the serialized settings shape is unchanged.
    pub auto_start_jobs: bool,
    pub orphan_cleanup_days: i32,
    pub repo_target_sweep_days: i32,
    pub bug_reports: bool,
    pub thinking_display_mode: ThinkingDisplayMode,
    pub transcript_text_size: TranscriptTextSize,
    pub transcript_density: TranscriptDensity,
    pub max_concurrent_executions: i32,
    #[serde(default = "default_max_paced_executions")]
    pub max_paced_executions: i32,
    pub thread_compact_threshold: f64,
    pub seed_budget_tokens: i32,
    pub seed_eras: i32,
    pub external_replies: ExternalReplyMode,
    pub log_level: LogLevel,
    pub log_retention_days: u64,
    #[serde(default)]
    pub updates: cairn_common::update_channel::UpdatesSettings,
    #[serde(default)]
    pub openrouter_routing: OpenRouterRouting,
    #[serde(default)]
    pub agy_subscription_tier: Option<AgySubscriptionTier>,
    #[serde(default)]
    pub agy_plan_choice: Option<String>,
    #[serde(default, rename = "routeCallsViaOpenRouter")]
    pub route_calls_via_openrouter: bool,
    #[serde(default)]
    pub private_dedicated_process_capacity: Option<u32>,
    #[serde(default)]
    pub channels: ChannelsConfig,
}

// WHY: Serialize is load-bearing: the cairn://settings drift guard serializes the
// default to enumerate the writable keys.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateSettings {
    pub expected_revision: Option<String>,
    pub models: Option<crate::allotment::ModelsConfig>,
    pub enabled_providers: Option<Vec<String>>,
    #[serde(default, deserialize_with = "deserialize_optional_nullable")]
    pub decision_model: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_optional_nullable")]
    pub image_model: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_optional_nullable")]
    pub speech_model: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_optional_nullable")]
    pub embedding_model: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_optional_nullable")]
    pub default_recipe: Option<Option<String>>,

    pub system_prompt: Option<String>,
    #[serde(default, deserialize_with = "deserialize_optional_nullable")]
    pub max_thinking_tokens: Option<Option<i32>>,
    pub merge_type: Option<MergeType>,
    pub auto_start_jobs: Option<bool>,
    pub orphan_cleanup_days: Option<i32>,
    pub repo_target_sweep_days: Option<i32>,
    pub bug_reports: Option<bool>,
    pub thinking_display_mode: Option<ThinkingDisplayMode>,
    pub transcript_text_size: Option<TranscriptTextSize>,
    pub transcript_density: Option<TranscriptDensity>,
    pub max_concurrent_executions: Option<i32>,
    pub max_paced_executions: Option<i32>,
    pub thread_compact_threshold: Option<f64>,
    pub seed_budget_tokens: Option<i32>,
    pub seed_eras: Option<i32>,
    pub external_replies: Option<ExternalReplyMode>,
    pub log_level: Option<LogLevel>,
    pub log_retention_days: Option<u64>,
    pub updates: Option<cairn_common::update_channel::UpdatesSettings>,
    pub openrouter_routing: Option<OpenRouterRouting>,
    #[serde(default, deserialize_with = "deserialize_optional_nullable")]
    pub agy_plan_choice: Option<Option<String>>,
    #[serde(rename = "routeCallsViaOpenRouter")]
    pub route_calls_via_openrouter: Option<bool>,
    pub private_dedicated_process_capacity: Option<u32>,
    pub channels: Option<ChannelsConfig>,
}

pub const DEFAULT_MAX_PACED_EXECUTIONS: i32 = 3;

fn default_max_paced_executions() -> i32 {
    DEFAULT_MAX_PACED_EXECUTIONS
}
