pub mod abnormal_exit;
pub mod adapter_bundle;
pub mod adjustment;
pub mod agent_start;
pub mod approvals;
pub mod archive;
pub mod atomic_rename;
pub mod auth;
pub mod authorization;
pub mod batch_progress;
pub mod blocking_append;
pub mod bucket_place;
pub mod buckets;
pub mod build_identity;
pub mod cache_distance;
pub mod cairnos_act;
pub mod call_shape;
pub mod callback_contract;
pub mod change_validation;
pub mod check_slice;
#[cfg(any(test, feature = "test-utils"))]
pub mod child_test;
pub mod claude_stores;
pub mod colocated_executor;
#[cfg(target_os = "linux")]
pub mod command_launcher;
pub mod companion_protocol;
pub mod conflict_scaffolding;
pub mod contract;
pub mod conversation_provider;
pub mod cow;
pub mod deliberate_exits;
pub mod delivery;
pub mod desktop_protocol;
pub mod dev_instance_home;
pub mod dev_instance_protocol;
pub mod duration;
pub mod executor_generation;
pub mod executor_paths;
pub mod executor_protocol;
pub mod executor_protocol_ledger;
pub mod executor_shorthand;
#[cfg(unix)]
pub mod finish_move;
pub mod git_command;
pub mod git_credential;
pub mod git_settings;
pub mod headlines;
pub mod home_entries;
pub mod home_retention;
pub mod identity;
pub mod ids;
pub mod imports;
pub mod inference_start_events;
pub mod install_staging;
pub mod installation_move;
pub mod js_call;
pub mod kernel_lock;
#[cfg(unix)]
pub mod lineage;
pub mod link_transport;
pub mod lock_proof;
#[cfg(any(test, feature = "test-utils"))]
pub mod log_capture;
pub mod logging;
#[cfg(all(unix, any(test, feature = "test-utils")))]
pub mod loopback_sshd;
pub mod mac_key;
#[cfg(any(test, feature = "approval-verification"))]
pub mod mac_key_verification;
pub mod machine;
pub mod maintenance;
pub mod mcp_address;
pub mod mcp_readiness;
pub mod memory;
pub mod move_override;
pub mod net;
pub mod node_profile;
pub mod object_grant;
pub mod operator_act;
pub mod operator_floor;
pub mod operator_stop;
pub mod owner_only;
pub mod path_kind;
pub mod path_suffix;
pub mod paths;
#[cfg(unix)]
pub mod pinned_ssh;
#[cfg(feature = "pinned-tls")]
pub mod pinned_tls;
pub mod pipe_health;
pub mod pq;
pub mod pr_action;
pub mod preview_shell;
pub mod private_file;
#[cfg(unix)]
pub mod return_move;
#[cfg(all(test, unix))]
mod test_child;

pub const SANDBOXED_DOCUMENT_JS: &str = include_str!("sandboxed_document.js");
pub mod process_exit;
pub mod process_identity;
pub mod protocol;
pub mod query;
pub mod read;
pub mod redirection_guard;
pub mod references;
pub mod remote_approval;
pub mod remote_gui;
pub mod requests;
pub mod retired_home;
pub mod retired_recipes;
pub mod run_admission;
pub mod run_contract;
pub mod run_grammar;
pub mod runtime;
pub mod scratch;
pub mod search_call;
pub mod secret_slot;
pub mod secret_store_backup_index;
pub mod security;
pub mod security_key;
#[cfg(any(test, feature = "approval-verification"))]
pub mod security_key_verification;
#[cfg(unix)]
pub mod send_move;
pub mod service;
pub mod service_protocol;
pub mod shell_words;
pub mod signed_in_tool;
pub mod skip_ledger;
pub mod sole_writer;
pub mod spawn;
pub mod ssh_provision;
pub mod stack_sample;
pub mod standing_grant;
pub mod started_programs;
pub mod task;
#[cfg(any(test, feature = "test-utils"))]
pub mod test_seal;
pub mod token_meter;
pub mod tool_forwarder;
pub mod toolchain_path;
pub mod toolchain_requirements;
pub mod update_channel;
pub mod upstream_base;
pub mod uri_refusal;
pub mod volume;
pub mod wire_vocabulary;
pub mod workspace_teardown;
pub mod write_contract;
