//! URI-addressable Cairn resources.
//!
//! This module owns the `cairn://` resource read domain. Protocol adapters such
//! as MCP should parse their transport payloads and delegate here.

mod actions;
mod agents;
pub mod browsers;
mod camps;
pub(crate) mod channels;
mod check_requests;
mod check_results;
mod codemap;
mod common;
pub(crate) mod db_rows;
mod dev_instances;
mod diff;
mod eras;
pub(crate) mod event_endpoints;
pub(crate) mod events;
pub(crate) mod executors;
pub(crate) mod feed;
mod files;
pub mod grants;
mod headlines;
pub mod home;
pub(crate) mod inference;
mod inference_generate;
mod inference_run;
pub(crate) use inference_run::stage_said as inference_run_stage_said;
mod issue;
mod labels;
pub(crate) mod library_listing;
mod messages;
pub(crate) mod models;
pub mod mutations;
pub(crate) mod node;
#[cfg(test)]
mod notice_tests;
pub(crate) mod operator;
mod pack_items;
pub mod packs;
pub(crate) mod paging;
pub(crate) mod posts;
mod progress;
mod project;
mod project_map;
mod publications;
pub mod queue;
mod read;
pub(crate) use read::grep_offset_is_line_window;
#[cfg(test)]
mod read_contract_tests;
mod rebase;
mod rebuilds;
mod recipes;
pub mod references;
mod reporters;
pub(crate) mod request_lifecycle;
mod requests;
mod responses;
mod routes;
mod services;
mod settings;
mod spend;
pub(crate) mod sql_policy;
pub(crate) mod sql_schema;
pub(crate) mod symbols;
pub(crate) mod tenets;
pub(crate) mod thread_seed;
mod threads;
mod transcript;
pub(crate) mod usage_capacity;
mod vcs;
mod workflows;

#[cfg(test)]
pub(crate) use common::affordance_for_kind;
pub(crate) use common::node_job_not_found_message;
pub(crate) use common::resolve_node_owner_id;
pub(crate) use common::{
    pointer_affordance_block, resolve_home_relative_against, resolve_home_relative_resource_uri,
};
pub(crate) use node::{
    reseed_verbatim_baseline_bytes, resolve_node_or_task_job_id,
    resolve_node_or_task_job_id_for_read,
};
pub(crate) use read::open_thread_store;
pub(crate) use read::run_condition_sql;
pub(crate) use read::{agent_sql_read, enter_query_only, render_sql_value, sql_value_to_json};
pub(crate) use read::{produce_cairn_resource, read_cairn_resource};
#[cfg(test)]
pub(crate) use rebase::read_node_rebase;
pub(crate) use rebase::{node_base_branch, NodeRebaseRows};
pub(crate) use thread_seed::{
    compose_node_seed, compose_thread_seed_with_policy, seed_tokens, SeedPolicy, ThreadSeed,
};
pub(crate) use transcript::{era_source_digest, navigation_passage_event_id};

/// One job's transcript exactly as `.../chat/raw?format=json` serves it: every
/// event reconstructed and passed through the quarantine gate. For offline
/// verification against a database file (the archive offload's clone
/// rehearsal), where there is no running app to read the resource from.
pub async fn render_job_chat_raw_json(db: &crate::storage::LocalDb, job_id: &str) -> String {
    node::render_job_chat_raw(db, job_id, transcript::RawTranscriptFormat::Json).await
}
