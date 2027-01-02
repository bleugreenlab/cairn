use serde_json::Value;

use super::{
    declaration, floor_for, native_client_may_ask, REMOTE_APPROVAL_COMMANDS,
    REMOTE_APPROVAL_REFUSALS, WITHHELD_COMMANDS,
};
use crate::identity::VerificationLevel::OperatorCredential;

const BROWSER_PANE: &str = "in-app browser panes are drawn by the Mac app that runs Cairn itself";
const DICTATION: &str = "dictation isn't available in a remote window yet";
const HOST_ACT_STEP: &str = "it belongs to an act done on the orchestrator's own machine";
const CUSTODY_STEP: &str = "the secret store is managed on the orchestrator's own machine";
const PROVISIONING: &str =
    "devices are set up over SSH only from the orchestrator's own machine; enroll one with a code instead";
const LOCAL_MCP: &str = "it writes the configuration of agents installed on the orchestrator's machine; run `cairn mcp` there";
const HOST_REPORT: &str = "it reports on the orchestrator's own machine, from that machine";
pub const GITHUB_SETUP: &str = "GitHub sends you back to a page that only opens in a browser on the orchestrator's own machine; connect GitHub there";

pub const REMOTE_DESKTOP_EXCEPTIONS: &[(&str, &str)] = &[
    ("create_browser", BROWSER_PANE),
    ("navigate_browser", BROWSER_PANE),
    ("back_browser", BROWSER_PANE),
    ("forward_browser", BROWSER_PANE),
    ("reload_browser", BROWSER_PANE),
    ("rehydrate_browser", BROWSER_PANE),
    ("render_browser_annotations", BROWSER_PANE),
    ("submit_browser_bridge_reply", BROWSER_PANE),
    ("submit_browser_network_capture", BROWSER_PANE),
    ("_desktop_browser_nav_event", BROWSER_PANE),
    ("_desktop_set_browser_annotate_mode", BROWSER_PANE),
    ("_desktop_update_browser_url_title", BROWSER_PANE),
    ("voice_cancel_transcription", DICTATION),
    ("voice_disable", DICTATION),
    ("voice_download_model", DICTATION),
    ("voice_enable", DICTATION),
    ("voice_remove", DICTATION),
    ("voice_set_dictation_mode", DICTATION),
    ("voice_set_input_device", DICTATION),
    ("voice_set_preferred_model", DICTATION),
    ("voice_status", DICTATION),
    ("voice_stream_cancel", DICTATION),
    ("voice_stream_feed", DICTATION),
    ("voice_stream_finish", DICTATION),
    ("voice_stream_start", DICTATION),
    ("voice_transcribe_file", DICTATION),
    (
        "open_cli_sign_in",
        "it opens a terminal on the orchestrator's machine; sign in from Providers instead",
    ),
    ("start_github_connect", GITHUB_SETUP),
    (
        "authorize_pack_credential",
        "it opens a browser on the orchestrator's machine; connect this provider there",
    ),
    (
        "copy_event_endpoint_secret",
        "it copies to the clipboard of the orchestrator's machine",
    ),
    (
        "ingest_staged_attachment",
        "it reads a file already on the orchestrator's machine; attach the file instead",
    ),
    (
        "install_desktop_update",
        "it restarts the app on the orchestrator's machine; update that machine there",
    ),
    ("report_desktop_presence", HOST_REPORT),
    ("install_local_mcp_client", LOCAL_MCP),
    ("uninstall_local_mcp_client", LOCAL_MCP),
    ("remote_gui_listener_status", PROVISIONING),
    ("remote_gui_provision_start", PROVISIONING),
    ("remote_gui_provision_list", PROVISIONING),
    ("remote_gui_provision_cancel", PROVISIONING),
    ("installation_move_check", HOST_ACT_STEP),
    ("installation_move_begin", HOST_ACT_STEP),
    ("installation_move_export", HOST_ACT_STEP),
    ("installation_move_export_status", HOST_ACT_STEP),
    ("installation_move_approval", HOST_ACT_STEP),
    ("installation_move_abandon", HOST_ACT_STEP),
    ("installation_move_release", HOST_ACT_STEP),
    ("workspace_export_preflight", HOST_ACT_STEP),
    ("workspace_export_prepare", HOST_ACT_STEP),
    ("workspace_reset_preflight", HOST_ACT_STEP),
    ("workspace_reset_prepare", HOST_ACT_STEP),
    ("workspace_uninstall_preflight", HOST_ACT_STEP),
    ("workspace_uninstall_prepare", HOST_ACT_STEP),
    ("workspace_teardown_progress", HOST_ACT_STEP),
    ("secret_store_backup_describe", CUSTODY_STEP),
    ("secret_store_configure_backup_key_prepare", CUSTODY_STEP),
    ("secret_store_issue_recovery_code_key_prepare", CUSTODY_STEP),
    ("secret_store_recovery_code_dismissed", CUSTODY_STEP),
    ("secret_store_recovery_confirm", CUSTODY_STEP),
    ("secret_store_reset_key_prepare", CUSTODY_STEP),
    ("secret_store_restore_key_prepare", CUSTODY_STEP),
];

pub const MAC_APP_COMMANDS: &[&str] = &[
    "security_keys_status",
    "security_keys_enroll",
    "security_keys_cancel",
    // WHY: Shows the page what the native prompt for a storage save would say,
    // through the runner's `operator_act_describe` native step.
    "describe_storage_save",
    // WHY: The Enclave key and its wrapped blobs are bound to this Mac's hardware,
    // so status and enrollment never leave the desktop.
    "mac_key_local_status",
    "mac_key_enroll",
    // WHY: A setup stick is written and its box approved on the Mac itself. The command never returns
    // the stick's token, and a remote window must not reach any part of it.
    "new_box",
    // WHY: Which orchestrator this Mac uses is decided on the Mac, and most of these run while no
    // local runner does.
    "remote_gui_state",
    "remote_gui_request",
    "remote_gui_reserve",
    "remote_gui_discard_request",
    "remote_gui_connect",
    "remote_gui_open",
    "remote_gui_renew",
    "remote_gui_add_approval_key",
    "remote_gui_leave",
    // WHY: Read from the move's record on this Mac, because after a move no local runner can answer.
    "installation_move_state",
    // WHY: Native code carries these out itself over SSH, and the runner has no such command. What it
    // sends the runner on the way is in `DESKTOP_NATIVE_STEPS`.
    "installation_move_send",
    "installation_move_finish",
    "installation_move_override_describe",
    "installation_move_override",
    "installation_move_old_copy",
    "installation_return_state",
    "installation_return_fetch",
    "installation_return_finish",
    "installation_return_give_up",
    "workspace_teardown_preview",
    "drain_pending_workspace_teardown",
    "drain_account_link_refusal",
    "workspace_teardown_quit",
    "apply_browser_command",
    // WHY: The desktop reads the host env file itself and answers key names only;
    // the runner deliberately never sees the file.
    "inspect_env_file",
    "browser_page_committed",
    "capture_browser",
    "check_for_update",
    "clear_browser_data",
    "install_update",
    "ensure_runner_running",
    "get_codex_install_command",
    "get_instance_label",
    "get_log_status",
    "get_mcp_binary_path",
    "get_mcp_install_command",
    "get_profiler_state",
    "get_runner_config",
    "get_runner_status",
    "hide_browser",
    "install_language_tools",
    "install_mcp_to_claude",
    "install_mcp_to_codex",
    "list_log_files",
    "log_from_frontend",
    "open_config_directory",
    "open_path_target",
    "pick_imports",
    "position_browser",
    "read_legacy_image",
    "read_log_entries",
    "renderer_heartbeat",
    "restart_runner",
    "sample_desktop_presence",
    "set_browser_annotate_mode",
    "set_native_profiler_enabled",
    "show_browser",
    "toggle_browser_devtools",
    "voice_authorize_capture",
];

const MAC_APP: &str = "it needs the Mac app's own window, not a remote one";

const BROWSER_ANSWER: &str = "only the Mac app's own code answers for the browser it runs";

const CONNECTION_SCREEN: &str =
    "keys and enrolled devices are managed in the Cairn app: choose Connection… in the menu bar";

pub fn remote_desktop_exceptions() -> impl Iterator<Item = (&'static str, &'static str)> {
    REMOTE_DESKTOP_EXCEPTIONS
        .iter()
        .chain(REMOTE_APPROVAL_REFUSALS)
        .copied()
        .chain(
            WITHHELD_COMMANDS
                .iter()
                .map(|entry| (entry.floor.command, "it is not available yet")),
        )
}

pub fn remote_desktop_refusal(command: &str) -> Option<String> {
    remote_desktop_exceptions()
        .find(|(declared, _)| *declared == command)
        .map(|(_, reason)| format!("{command} is not available in a remote window: {reason}"))
}

pub fn remote_page_exceptions() -> impl Iterator<Item = (&'static str, &'static str)> {
    remote_desktop_exceptions().chain(
        REMOTE_APPROVAL_COMMANDS
            .iter()
            .filter(|(command, _, _)| native_client_may_ask(command))
            .map(|(command, _, _)| (*command, CONNECTION_SCREEN))
            .chain(MAC_APP_COMMANDS.iter().map(|command| (*command, MAC_APP)))
            .chain(std::iter::once((
                crate::desktop_protocol::REMOTE_BROWSER_REPORT,
                BROWSER_ANSWER,
            ))),
    )
}

pub fn may_need_signature(command: &str, args: &Value) -> bool {
    declaration(command).is_some_and(|entry| entry.rule.maximum() > OperatorCredential)
        && floor_for(command, args) != Some(OperatorCredential)
}
