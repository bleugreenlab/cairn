//! The `cairn://` resource surface: every reader, writer and renderer of a
//! Cairn address.
//!
//! This crate sits above the engine. It reaches cairn-core through the
//! `internal-api` facade, and the engine reaches it only through the
//! [`cairn_core::internal::resource_support::port::ResourcePort`] it is built
//! with, whose one production implementation is [`ResourcesHost`]. Protocol
//! adapters such as MCP parse their transport payloads and delegate here.

// The layout of the deepest test futures exceeds the default 128, as in
// cairn-core, whose futures these compose.
#![recursion_limit = "256"]

// Seal the cairn-resources test binary away from every live Cairn home before
// any test runs; see `cairn_common::test_seal`.
#[cfg(test)]
ctor::declarative::ctor! {
    #[ctor(unsafe)]
    fn seal_test_process() {
        // The embedded executor relaunches this binary as its authenticated
        // helper. Dispatch before the seal changes the workload's environment.
        #[cfg(unix)]
        if let Some(exit) = cairn_exec::launch_broker::dispatch_helper() {
            std::process::exit(if exit == std::process::ExitCode::SUCCESS { 0 } else { 1 });
        }
        cairn_common::test_seal::seal_process();
        cairn_checkenv::install_test_identity();
    }
}

// The cairn-core fixtures these tests share build their orchestrators with
// `surface_testing::surface_ports()`; in this binary that is the real surface.
#[cfg(test)]
ctor::declarative::ctor! {
    #[ctor(unsafe)]
    fn install_resource_port() {
        cairn_core::surface_testing::install_surface_ports(test_support::test_surface_ports());
    }
}
#[cfg(any(test, feature = "test-utils"))]
mod test_support;

#[cfg(test)]
mod address_wiring_tests;

/// What the core tests in `tests/main/from_core` reach inside this crate: its
/// shared fixtures, and the internal readers and doors they observe the engine
/// through.
#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    pub use crate::read::{produce_cairn_resource, read_cairn_resource};
    pub use crate::render_job_chat_raw_json;
    pub use crate::test_support::*;

    pub mod mutations {
        pub use crate::mutations::dispatch::{
            dispatch_resource_change, dispatch_resource_change_under_store,
        };
    }
    pub mod events {
        pub use crate::events::{list, member, render_feedback};
    }
    pub mod channels {
        pub use crate::channels::{operator_read, operator_write};
    }
    pub mod models {
        pub use crate::models::{render_catalog, render_ladder, render_selection};
    }
    pub mod posts {
        pub use crate::posts::read_post;
    }
    pub mod feed {
        pub use crate::feed::resolve_feed_home;
    }
    pub mod request_lifecycle {
        pub use crate::request_lifecycle::read_request;
    }
    pub mod tenets {
        pub use crate::tenets::read_entity;
    }
    pub mod packs {
        pub use crate::packs::read_packs;
    }
}

pub use host::ResourcesHost;

mod actions;
mod agents;
pub mod browsers;
mod camps;
pub(crate) mod channels;
mod check_requests;
mod check_results;
mod child_threads;
mod codemap;
mod common;
pub(crate) mod db_rows;
mod dev_instances;
mod diff;
mod eras;
pub(crate) mod event_endpoints;
pub(crate) mod events;
mod execution_output;
pub(crate) mod executors;
pub(crate) mod feed;
mod files;
pub mod grants;
mod headlines;
pub mod home;
pub mod host;
mod inference;
mod inference_generate;
mod inference_run;
mod status;
pub(crate) use inference_run::stage_said as inference_run_stage_said;
mod issue;
mod labels;
mod library_scope;
mod logs;
mod messages;
mod metrics;
pub(crate) mod models;
pub mod mutations;
pub mod navigation;
pub(crate) mod node;
#[cfg(test)]
mod notice_tests;
pub(crate) mod operator;
mod pack_items;
pub mod packs;
pub(crate) mod posts;
mod previews;
mod progress;
mod project;
mod project_map;
mod publications;
mod pull_requests;
pub mod queue;
mod read;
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
pub(crate) mod symbols;
pub(crate) mod tenets;
pub(crate) mod thread_seed;
mod threads;
mod transcript;
pub(crate) mod usage_capacity;
mod vcs;
mod workflows;

pub(crate) use common::resolve_node_owner_id;
pub(crate) use node::reseed_verbatim_baseline_bytes;
pub(crate) use read::agent_sql_read;
pub(crate) use read::open_thread_store;
pub(crate) use read::run_condition_sql;
pub(crate) use read::typed_sql::read_typed_sql;
pub(crate) use read::{produce_cairn_resource, read_cairn_resource};
#[cfg(test)]
pub(crate) use rebase::read_node_rebase;
pub(crate) use rebase::{node_base_branch, NodeRebaseRows};
pub(crate) use thread_seed::{
    compose_node_seed, compose_replacement_node_seed, compose_replacement_thread_seed,
    compose_thread_seed_with_policy,
};
pub(crate) use transcript::{era_source_digest, navigation_passage_event_id};
pub use transcript::{transcript_prefix_before, EventItemBoundary};

/// One job's transcript exactly as `.../chat/raw?format=json` serves it: every
/// event reconstructed and passed through the quarantine gate. For offline
/// verification against a database file (the archive offload's clone
/// rehearsal), where there is no running app to read the resource from.
pub async fn render_job_chat_raw_json(
    db: &cairn_core::internal::storage::LocalDb,
    job_id: &str,
) -> Result<String, String> {
    node::render_job_chat_raw(db, job_id, transcript::RawTranscriptFormat::Json).await
}
