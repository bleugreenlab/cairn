use serde_json::Value;

use crate::authorization::AuthorityLifetimeKind;
use crate::identity::{VerificationLevel, VerificationMethod};
use crate::requests::RequestKind;
use VerificationLevel::{LocalUserVerification, OperatorCredential};

mod remote_desktop;

pub use remote_desktop::{
    may_need_signature, remote_desktop_exceptions, remote_desktop_refusal, remote_page_exceptions,
    GITHUB_SETUP, MAC_APP_COMMANDS, REMOTE_DESKTOP_EXCEPTIONS,
};

#[derive(Clone, Copy)]
pub enum FloorRule {
    Fixed(VerificationLevel),
    PerAct {
        min: VerificationLevel,
        max: VerificationLevel,
        classify: fn(&Value) -> VerificationLevel,
    },
    PerRequestKind,
    InForce,
    ResourceScoped,
}

impl FloorRule {
    pub fn maximum(self) -> VerificationLevel {
        match self {
            Self::Fixed(level) | Self::PerAct { max: level, .. } => level,
            Self::InForce => LocalUserVerification,
            Self::ResourceScoped => OperatorCredential,
            Self::PerRequestKind => RequestKind::ALL
                .into_iter()
                .map(RequestKind::verification_floor)
                .max()
                .unwrap_or(LocalUserVerification),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Evidence {
    Any,
    DeviceOwner,
    Signature,
}

impl Evidence {
    pub fn admits(self, method: VerificationMethod) -> bool {
        match self {
            Self::Any => true,
            Self::DeviceOwner => matches!(
                method,
                VerificationMethod::DeviceOwnerAuthentication
                    | VerificationMethod::MacSecureEnclaveUserPresence
            ),
            Self::Signature => matches!(
                method,
                VerificationMethod::MacSecureEnclaveUserPresence
                    | VerificationMethod::Fido2SecurityKeyUserPresence
            ),
        }
    }
}

pub struct OperatorFloor {
    pub command: &'static str,
    pub rule: FloorRule,
    pub evidence: Evidence,
    pub reason: &'static str,
}

const fn fixed(
    command: &'static str,
    level: VerificationLevel,
    evidence: Evidence,
    reason: &'static str,
) -> OperatorFloor {
    OperatorFloor {
        command,
        rule: FloorRule::Fixed(level),
        evidence,
        reason,
    }
}

pub const OPERATOR_FLOORS: &[OperatorFloor] = &[
    fixed(
        "operator_act_key_prepare",
        OperatorCredential,
        Evidence::Any,
        "Issues an operator-act challenge without applying it",
    ),
    fixed(
        "operator_act_describe",
        OperatorCredential,
        Evidence::Any,
        "Describes a stored act for the native verification prompt",
    ),
    fixed(
        "security_keys_revoke",
        LocalUserVerification,
        Evidence::DeviceOwner,
        "Changes which keys can verify future acts",
    ),
    fixed(
        "mac_key_status",
        OperatorCredential,
        Evidence::Any,
        "Reads this Mac's key state without changing it",
    ),
    fixed(
        "mac_key_prepare_enrollment",
        LocalUserVerification,
        Evidence::Any,
        "Enrolling a key creates lasting authority: a security key vouches when one is active, otherwise the first-key carve-out admits a device-owner check and announces it",
    ),
    fixed(
        "mac_key_prepare_recovery",
        OperatorCredential,
        Evidence::Any,
        "Issues an enrollment ceremony only to the enrolled device that root's recovery permitted, for the one key it named",
    ),
    fixed(
        "mac_key_finish_enrollment",
        OperatorCredential,
        Evidence::Any,
        "Consumes only the single-use ceremony a verified prepare issued, with the new key's possession signatures",
    ),
    fixed(
        "mac_key_remove",
        LocalUserVerification,
        Evidence::Signature,
        "Removes the key at once, so it needs a runner-verifiable signature",
    ),
    fixed(
        "mac_key_request_forced_removal",
        LocalUserVerification,
        Evidence::DeviceOwner,
        "The lost-key recovery path: a device-owner check under its carve-out, effective only after 72 hours",
    ),
    fixed(
        "mac_key_cancel_forced_removal",
        LocalUserVerification,
        Evidence::Signature,
        "Cancelling a forced removal must not be forgeable",
    ),
    fixed(
        "remote_client_enroll",
        LocalUserVerification,
        Evidence::Signature,
        "Enrolling a remote device creates lasting operator-level authority, so it needs a runner-verified signature from this Mac's key or a security key, never a timestamp",
    ),
    fixed(
        "remote_client_list",
        OperatorCredential,
        Evidence::Any,
        "Lists enrolled remote devices without changing them",
    ),
    fixed(
        "remote_client_revoke",
        OperatorCredential,
        Evidence::Any,
        "Revoking a remote device only removes authority; it cannot change which keys verify future acts",
    ),
    fixed(
        "list_operator_requests",
        OperatorCredential,
        Evidence::Any,
        "Lists the installation's operator requests",
    ),
    fixed(
        "get_operator_request",
        OperatorCredential,
        Evidence::Any,
        "Reads or refreshes an installation operator request",
    ),
    OperatorFloor {
        command: "accept_operator_request",
        rule: FloorRule::PerRequestKind,
        evidence: Evidence::Any,
        reason: "Releases the privileged act frozen on a request card",
    },
    fixed(
        "remote_gui_listener_status",
        OperatorCredential,
        Evidence::Any,
        "Reads the remote GUI listener's bind and certificate pin",
    ),
    fixed(
        "remote_gui_provision_start",
        OperatorCredential,
        Evidence::Any,
        "Probes an SSH host for a remote GUI; no grant exists until a separately verified mint",
    ),
    fixed(
        "remote_gui_provision_list",
        OperatorCredential,
        Evidence::Any,
        "Reads remote GUI provisioning progress without changing it",
    ),
    fixed(
        "remote_gui_provision_cancel",
        OperatorCredential,
        Evidence::Any,
        "Abandons a remote GUI provisioning and invalidates its unredeemed grant",
    ),
    fixed(
        "confirm_settings_change",
        OperatorCredential,
        Evidence::Any,
        "Confirms a desktop settings draft with ephemeral input; acceptance enforces the reviewed draft's floor",
    ),
    fixed(
        "pending_accounts_sign_in",
        OperatorCredential,
        Evidence::Any,
        "Reads which account sign-ins an Accounts settings draft still awaits",
    ),
    fixed(
        "revise_operator_request",
        OperatorCredential,
        Evidence::Any,
        "Changes a pending settings draft without approving it",
    ),
    fixed(
        "decline_operator_request",
        OperatorCredential,
        Evidence::Any,
        "Closes a pending operator card without authorizing its act",
    ),
    fixed(
        "install_desktop_update",
        OperatorCredential,
        Evidence::Any,
        "Installs a desktop release the desktop verified, on the operator's click in its prompt",
    ),
    fixed(
        "cancel_operator_request",
        OperatorCredential,
        Evidence::Any,
        "Stops an accepted act where the consumer permits cancellation",
    ),
    fixed(
        "proceed_operator_request",
        OperatorCredential,
        Evidence::Any,
        "Ends an accepted act early so a waiting rebuild relaunches",
    ),
    fixed(
        "supply_secret_slot",
        LocalUserVerification,
        Evidence::Any,
        "Binds a credential to a consumer",
    ),
    fixed(
        "supply_contribution_fields",
        OperatorCredential,
        Evidence::Any,
        "Writing a pull-request field: authorship the card's Touch ID acceptance later binds",
    ),
    fixed(
        "choose_contribution_stacking",
        OperatorCredential,
        Evidence::Any,
        "Choosing whether a cut stacks on another contribution: a choice the card's Touch ID acceptance later binds",
    ),
    fixed(
        "secret_store_issue_recovery_code",
        LocalUserVerification,
        Evidence::Any,
        "Issues recovery material for the secret store",
    ),
    fixed(
        "secret_store_recovery_confirm",
        OperatorCredential,
        Evidence::Any,
        "Records the operator's acknowledgment that the current recovery code was saved",
    ),
    fixed(
        "secret_store_recovery_code_dismissed",
        OperatorCredential,
        Evidence::Any,
        "Releases a displayed code from the temporary scrub hold",
    ),
    fixed(
        "secret_store_backup_describe",
        OperatorCredential,
        Evidence::Any,
        "Describes the exact destination for a sealed backup approval",
    ),
    fixed(
        "secret_store_configure_backup_key_prepare",
        OperatorCredential,
        Evidence::Any,
        "Prepares a challenge; submitting the act still requires proof",
    ),
    fixed(
        "secret_store_configure_backup",
        LocalUserVerification,
        Evidence::Any,
        "Changes protection or approves an exact destination for sealed secret store backups",
    ),
    fixed(
        "secret_store_restore",
        LocalUserVerification,
        Evidence::Any,
        "Restores custody of stored credentials",
    ),
    fixed(
        "secret_store_reset",
        LocalUserVerification,
        Evidence::Any,
        "Resets custody of stored credentials",
    ),
    fixed(
        "secret_store_status_detail",
        OperatorCredential,
        Evidence::Any,
        "Reads escrow metadata and its operator journal without revealing codes",
    ),
    fixed(
        "storage_backend_check",
        OperatorCredential,
        Evidence::Any,
        "Runs one storage probe using the slot's existing grant",
    ),
    fixed(
        "storage_destination_check",
        OperatorCredential,
        Evidence::Any,
        "Probes a candidate backup destination with one listing or a scratch write, and never marks a folder",
    ),
    fixed(
        "storage_backup_instances",
        OperatorCredential,
        Evidence::Any,
        "Lists backup instances from a configured backup destination",
    ),
    fixed(
        "storage_backup_list",
        OperatorCredential,
        Evidence::Any,
        "Lists snapshots from a configured backup destination",
    ),
    fixed(
        "storage_backup_run",
        OperatorCredential,
        Evidence::Any,
        "Runs a backup to a configured backup destination with its existing grant",
    ),
    fixed(
        "storage_backup_verify",
        OperatorCredential,
        Evidence::Any,
        "Verifies a snapshot in a configured backup destination with its existing grant",
    ),
    fixed(
        "storage_restore",
        OperatorCredential,
        Evidence::Any,
        "Restores a snapshot into an empty directory outside live paths",
    ),
    fixed(
        "installation_move_check",
        OperatorCredential,
        Evidence::Any,
        "Reports what would stop this installation from moving to another machine; it names credentials and never reads out their values",
    ),
    fixed(
        "installation_move_begin",
        OperatorCredential,
        Evidence::Any,
        "Pauses this installation for a move; nothing leaves the machine, the operator can abandon it, and releasing the data key is approved separately",
    ),
    fixed(
        "installation_move_export",
        OperatorCredential,
        Evidence::Any,
        "Writes a snapshot of a quiet installation into a private folder in its own Cairn home; nothing leaves the machine, and releasing the data key is approved separately",
    ),
    fixed(
        "installation_move_export_status",
        OperatorCredential,
        Evidence::Any,
        "Reads the newest export's progress without changing it",
    ),
    fixed(
        "installation_move_approve",
        LocalUserVerification,
        Evidence::Signature,
        "Approves sending this installation's data key to another machine, which checks the signature again, so a timestamp is not enough",
    ),
    fixed(
        "installation_move_approval",
        OperatorCredential,
        Evidence::Any,
        "Returns a quiet move's stored approval, which the Mac app sends to the other machine and checks its SSH key against; it holds signatures and no secret, and changes nothing",
    ),
    fixed(
        "installation_move_abandon",
        OperatorCredential,
        Evidence::Any,
        "Ends a move whose data key was never released; it only withdraws access and approvals, and the installation runs here again",
    ),
    fixed(
        "installation_move_release",
        OperatorCredential,
        Evidence::Any,
        "Releases the data key only under the operator's stored, signed approval of that move, copy and machine, which it verifies again; the answer opens only with the approved machine's key",
    ),
    fixed(
        "storage_settings_status",
        OperatorCredential,
        Evidence::Any,
        "Reads where this installation stores its data and whether a saved change waits for a restart",
    ),
    fixed(
        "storage_backend_slots",
        OperatorCredential,
        Evidence::Any,
        "Lists the labels of slots granted to the storage backend without unsealing a value",
    ),
    fixed(
        "storage_backend_slot_request",
        OperatorCredential,
        Evidence::Any,
        "Files a card asking for the storage backend's credential; it grants nothing, and storing a value on the card is verified there",
    ),
    OperatorFloor {
        command: "storage_backend_save",
        rule: FloorRule::InForce,
        evidence: Evidence::Any,
        reason: "Changing where data is stored, or which slot signs for it, moves the installation's history; a cache budget alone does not",
    },
    OperatorFloor {
        command: "storage_backup_save",
        rule: FloorRule::InForce,
        evidence: Evidence::Any,
        reason: "Turning off, thinning or delaying backups reduces what can be recovered; increasing them does not",
    },
    OperatorFloor {
        command: "storage_destination_save",
        rule: FloorRule::InForce,
        evidence: Evidence::Any,
        reason: "Adding or moving a backup destination sends the installation's history somewhere new, and thinning one reduces what can be recovered; a label or a deeper schedule does not",
    },
    OperatorFloor {
        command: "storage_destination_remove",
        rule: FloorRule::InForce,
        evidence: Evidence::Any,
        reason: "Removing a backup destination stops backups going there",
    },
    fixed(
        "answer_tenet",
        OperatorCredential,
        Evidence::Any,
        "Records the operator's answer to a tenet question",
    ),
    fixed(
        "add_tenet_supersedes",
        OperatorCredential,
        Evidence::Any,
        "Records which written guidance supersedes an older tenet",
    ),
    fixed(
        "save_project_preferences",
        OperatorCredential,
        Evidence::Any,
        "Changes text every agent in the project reads in its system prompt",
    ),
    fixed(
        "set_preferred_transport",
        OperatorCredential,
        Evidence::Any,
        "Changes which transport agents are told the operator prefers",
    ),
    fixed(
        "mark_headlines_seen",
        OperatorCredential,
        Evidence::Any,
        "Advances the operator's unread state",
    ),
    fixed(
        "approve_job",
        OperatorCredential,
        Evidence::Any,
        "Releases a job awaiting operator approval",
    ),
    fixed(
        "authorize_purpose_overlap",
        OperatorCredential,
        Evidence::Any,
        "Allows work whose purpose overlaps ongoing work",
    ),
    fixed(
        "add_remote_executor",
        OperatorCredential,
        Evidence::Any,
        "Enrolls a machine that runs this installation's work",
    ),
    fixed(
        "rename_remote_executor",
        OperatorCredential,
        Evidence::Any,
        "Changes the name placement addresses a machine by",
    ),
    fixed(
        "set_executor_runtime_policy",
        OperatorCredential,
        Evidence::Any,
        "Changes a machine's memory, disk and concurrency limits",
    ),
    fixed(
        "set_executor_role",
        OperatorCredential,
        Evidence::Any,
        "Changes which work a machine accepts",
    ),
    fixed(
        "release_residency",
        OperatorCredential,
        Evidence::Any,
        "Ends work held in a machine's execution environment",
    ),
    fixed(
        "regenerate_executor_listener_certificate",
        OperatorCredential,
        Evidence::Any,
        "Stages a new certificate for the listener machines dial",
    ),
    fixed(
        "force_listener_rotation_cutover",
        OperatorCredential,
        Evidence::Any,
        "Promotes a listener certificate, stranding machines that have not acknowledged it",
    ),
    fixed(
        "can_manage_fleet",
        OperatorCredential,
        Evidence::Any,
        "Reports whether the caller holds the authority fleet changes need",
    ),
    fixed(
        "create_executor_enrollment_grant",
        OperatorCredential,
        Evidence::Any,
        "Mints a grant that enrolls a machine",
    ),
    fixed(
        "revoke_executor_enrollment",
        OperatorCredential,
        Evidence::Any,
        "Ends a machine's enrollment",
    ),
    fixed(
        "create_companion_enrollment_grant",
        OperatorCredential,
        Evidence::Any,
        "Mints a grant that enrolls a companion device",
    ),
    fixed(
        "revoke_companion_enrollment",
        OperatorCredential,
        Evidence::Any,
        "Ends a companion device's enrollment",
    ),
    fixed(
        "clear_executor_legacy_drain",
        OperatorCredential,
        Evidence::Any,
        "Clears a legacy executor admission hold",
    ),
    fixed(
        "remove_remote_executor",
        OperatorCredential,
        Evidence::Any,
        "Detaches a machine from the configured fleet",
    ),
    fixed(
        "set_executor_drain_mode",
        OperatorCredential,
        Evidence::Any,
        "Controls scheduler admission for work on a machine",
    ),
    fixed(
        "set_machine_services",
        OperatorCredential,
        Evidence::Any,
        "Changes a machine's advertised service assignments",
    ),
    fixed(
        "provision_node",
        OperatorCredential,
        Evidence::Any,
        "Runs the dedicated-node provisioning script as root on an enrolled machine",
    ),
    fixed(
        "copy_event_endpoint_secret",
        OperatorCredential,
        Evidence::Any,
        "Copies the ingress signing secret into the operator's clipboard flow",
    ),
    fixed(
        "create_project",
        OperatorCredential,
        Evidence::Any,
        "Adds a project to the operator's installation",
    ),
    fixed(
        "fork_github_repository",
        OperatorCredential,
        Evidence::Any,
        "Creates a fork using the operator's GitHub access",
    ),
    fixed(
        "clone_github_repository",
        OperatorCredential,
        Evidence::Any,
        "Copies a GitHub repository into a local checkout",
    ),
    fixed(
        "create_thread",
        OperatorCredential,
        Evidence::Any,
        "Creates a conversation owned by the operator",
    ),
    fixed(
        "start_onboarding_thread",
        OperatorCredential,
        Evidence::Any,
        "Starts the operator's first-run conversation",
    ),
    fixed(
        "initialize_root_thread",
        OperatorCredential,
        Evidence::Any,
        "Creates a project's Home chat from the operator's choice of starting point",
    ),
    fixed(
        "update_thread",
        OperatorCredential,
        Evidence::Any,
        "Allows operator-only thread edits; ordinary edits keep their agent permissions",
    ),
    fixed(
        "create_child_task",
        OperatorCredential,
        Evidence::Any,
        "Lets the operator create a child in a run's task tree",
    ),
    fixed(
        "delete_orphaned_event_endpoint",
        OperatorCredential,
        Evidence::Any,
        "Retires an ingress endpoint without an owning project",
    ),
    fixed(
        "prepare_linear_connection",
        OperatorCredential,
        Evidence::Any,
        "Creates the public webhook address a project's Linear app will call",
    ),
    fixed(
        "save_linear_app",
        OperatorCredential,
        Evidence::Any,
        "Stores the Linear app's credentials for one project",
    ),
    fixed(
        "start_linear_sign_in",
        OperatorCredential,
        Evidence::Any,
        "Issues the one-time state that lets a Linear workspace connect to a project",
    ),
    fixed(
        "set_linear_handler_thread",
        OperatorCredential,
        Evidence::Any,
        "Chooses which thread receives messages from a Linear workspace",
    ),
    fixed(
        "disconnect_linear",
        OperatorCredential,
        Evidence::Any,
        "Revokes a project's Linear sign-in and webhook address and deletes its credentials",
    ),
    fixed(
        "dismiss_operator_replacement",
        OperatorCredential,
        Evidence::Any,
        "Drops the draft of a replacement delivery",
    ),
    fixed(
        "enqueue_user_message",
        OperatorCredential,
        Evidence::Any,
        "Queues a message as the operator",
    ),
    fixed(
        "get_editable_operator_delivery",
        OperatorCredential,
        Evidence::Any,
        "Reads the operator's delivery for editing",
    ),
    fixed(
        "get_pending_operator_replacement",
        OperatorCredential,
        Evidence::Any,
        "Reads the operator's pending replacement draft",
    ),
    fixed(
        "replace_operator_delivery",
        OperatorCredential,
        Evidence::Any,
        "Updates a previously delivered operator message",
    ),
    fixed(
        "get_web_provider_choices",
        OperatorCredential,
        Evidence::Any,
        "Reads the web provider choices available on this installation",
    ),
    fixed(
        "inference_delete_profile",
        OperatorCredential,
        Evidence::Any,
        "Uses or manages the operator's inference resources",
    ),
    fixed(
        "inference_generate_start",
        OperatorCredential,
        Evidence::Any,
        "Uses or manages the operator's inference resources",
    ),
    fixed(
        "inference_load",
        OperatorCredential,
        Evidence::Any,
        "Uses or manages the operator's inference resources",
    ),
    fixed(
        "inference_register_model",
        OperatorCredential,
        Evidence::Any,
        "Uses or manages the operator's inference resources",
    ),
    fixed(
        "inference_reverify_profile",
        OperatorCredential,
        Evidence::Any,
        "Uses or manages the operator's inference resources",
    ),
    fixed(
        "inference_run",
        OperatorCredential,
        Evidence::Any,
        "Uses or manages the operator's inference resources",
    ),
    fixed(
        "inference_run_cancel",
        OperatorCredential,
        Evidence::Any,
        "Uses or manages the operator's inference resources",
    ),
    fixed(
        "inference_save_profile",
        OperatorCredential,
        Evidence::Any,
        "Uses or manages the operator's inference resources",
    ),
    fixed(
        "inference_set_pinned",
        OperatorCredential,
        Evidence::Any,
        "Uses or manages the operator's inference resources",
    ),
    fixed(
        "inference_set_unload_idle",
        OperatorCredential,
        Evidence::Any,
        "Uses or manages the operator's inference resources",
    ),
    fixed(
        "inference_set_warm",
        OperatorCredential,
        Evidence::Any,
        "Uses or manages the operator's inference resources",
    ),
    fixed(
        "inference_trial_cancel",
        OperatorCredential,
        Evidence::Any,
        "Uses or manages the operator's inference resources",
    ),
    fixed(
        "inference_trial_prompt",
        OperatorCredential,
        Evidence::Any,
        "Uses or manages the operator's inference resources",
    ),
    fixed(
        "inference_try",
        OperatorCredential,
        Evidence::Any,
        "Uses or manages the operator's inference resources",
    ),
    fixed(
        "inference_unload",
        OperatorCredential,
        Evidence::Any,
        "Uses or manages the operator's inference resources",
    ),
    fixed(
        "inference_verify_profile",
        OperatorCredential,
        Evidence::Any,
        "Uses or manages the operator's inference resources",
    ),
    fixed(
        "ingest_staged_attachment",
        OperatorCredential,
        Evidence::Any,
        "Imports a desktop-staged attachment into a conversation",
    ),
    fixed(
        "inline_page_read",
        OperatorCredential,
        Evidence::Any,
        "Lets the desktop operator read an inline page's rows",
    ),
    fixed(
        "inline_page_save",
        OperatorCredential,
        Evidence::Any,
        "Creates a thread page at the desktop operator's request",
    ),
    fixed(
        "install_pack",
        OperatorCredential,
        Evidence::Any,
        "Installs reusable definitions on the runner",
    ),
    fixed(
        "list_approval_enrollments",
        OperatorCredential,
        Evidence::Any,
        "Lists the approval phones available to the operator",
    ),
    OperatorFloor {
        command: "operator_settings_save",
        rule: FloorRule::InForce,
        evidence: Evidence::Any,
        reason:
            "Settings saves that widen an agent definition's effective fence grant new authority",
    },
    fixed(
        "move_queue_item",
        OperatorCredential,
        Evidence::Any,
        "Changes the operator's queue ordering",
    ),
    fixed(
        "park_queue_item",
        OperatorCredential,
        Evidence::Any,
        "Removes a queued item from immediate scheduling",
    ),
    fixed(
        "override_operator_hold",
        OperatorCredential,
        Evidence::Any,
        "Releases a run from an operator hold",
    ),
    fixed(
        "page_badge",
        OperatorCredential,
        Evidence::Any,
        "Updates the badge for an operator-viewed page",
    ),
    fixed(
        "page_log_event",
        OperatorCredential,
        Evidence::Any,
        "Appends a page runtime event with the desktop's attribution",
    ),
    fixed(
        "page_read",
        OperatorCredential,
        Evidence::Any,
        "Lets the operator read the page's declared data",
    ),
    fixed(
        "page_service",
        OperatorCredential,
        Evidence::Any,
        "Calls a page's declared service with operator attribution",
    ),
    fixed(
        "page_write",
        OperatorCredential,
        Evidence::Any,
        "Lets the operator write a page's declared data",
    ),
    fixed(
        "remove_stored_object",
        OperatorCredential,
        Evidence::Any,
        "Removes an object from the installation's storage",
    ),
    OperatorFloor {
        command: "update_execution_agent",
        rule: FloorRule::InForce,
        evidence: Evidence::Any,
        reason: "A snapshot edit that widens the in-force fence grants new authority",
    },
    OperatorFloor {
        command: "set_fence_command_accepted",
        rule: FloorRule::PerAct {
            min: OperatorCredential,
            max: LocalUserVerification,
            classify: accepted_fence_command_floor,
        },
        evidence: Evidence::Any,
        reason: "Adding an accepted command widens containment; removing it narrows",
    },
    OperatorFloor {
        command: "respond_to_permission",
        rule: FloorRule::PerAct {
            min: OperatorCredential,
            max: LocalUserVerification,
            classify: permission_floor,
        },
        evidence: Evidence::Any,
        reason: "Long-lived grants and disabling a run's fence widen authority",
    },
    fixed(
        "respond_to_prompt",
        OperatorCredential,
        Evidence::Any,
        "Answers a question as the operator without minting authority",
    ),
    fixed(
        "reregister_relay_channel",
        OperatorCredential,
        Evidence::Any,
        "Refreshes an existing relay registration",
    ),
    fixed(
        "restore_pack",
        OperatorCredential,
        Evidence::Any,
        "Restores installed reusable definitions",
    ),
    fixed(
        "mint_capacity_grant",
        LocalUserVerification,
        Evidence::Any,
        "Authorizes bounded capacity leases for one standing service on one executor",
    ),
    fixed(
        "revoke_authority_grant",
        OperatorCredential,
        Evidence::Any,
        "Withdraws existing authority rather than creating it",
    ),
    fixed(
        "revoke_reach_label",
        OperatorCredential,
        Evidence::Any,
        "Withdraws a standing grant of reach rather than creating it",
    ),
    fixed(
        "revoke_project_library_trust",
        OperatorCredential,
        Evidence::Any,
        "Stops trusting project-supplied definitions",
    ),
    fixed(
        "revoke_served_api_client",
        OperatorCredential,
        Evidence::Any,
        "Withdraws a served API client's access",
    ),
    fixed(
        "set_served_api_client_correspondence",
        OperatorCredential,
        Evidence::Any,
        "Changes the correspondence assigned to an existing API client",
    ),
    fixed(
        "install_local_mcp_client",
        OperatorCredential,
        Evidence::Any,
        "Enrolls a local outside-agent MCP client",
    ),
    fixed(
        "uninstall_local_mcp_client",
        OperatorCredential,
        Evidence::Any,
        "Revokes a local outside-agent MCP client",
    ),
    fixed(
        "mint_served_api_client",
        OperatorCredential,
        Evidence::Any,
        "Issues a credential for the served API",
    ),
    fixed(
        "set_served_api_lan_access",
        OperatorCredential,
        Evidence::Any,
        "Changes the served API's network reach",
    ),
    fixed(
        "trust_project_library",
        OperatorCredential,
        Evidence::Any,
        "Trusts project-supplied definitions",
    ),
    fixed(
        "update_issue_status",
        OperatorCredential,
        Evidence::Any,
        "Records the operator's lifecycle decision for an issue",
    ),
    fixed(
        "update_job_status",
        OperatorCredential,
        Evidence::Any,
        "Records the operator's lifecycle decision for a job",
    ),
    fixed(
        "patch_execution_output_pins",
        OperatorCredential,
        Evidence::Any,
        "Changes an execution output item's chat chart pins",
    ),
    fixed(
        "set_roadmap_status",
        OperatorCredential,
        Evidence::Any,
        "Pauses, closes, resumes or reopens a project roadmap",
    ),
    OperatorFloor {
        command: "read_db",
        rule: FloorRule::ResourceScoped,
        evidence: Evidence::Any,
        reason: "The installation database requires operator authority; thread databases retain project scope",
    },
    OperatorFloor {
        command: "read_address",
        rule: FloorRule::ResourceScoped,
        evidence: Evidence::Any,
        reason: "The addressed resource decides whether installation operator authority is required",
    },
    fixed(
        "write_db_rows",
        OperatorCredential,
        Evidence::Any,
        "Applies a direct mutation to stored project data",
    ),
    fixed(
        "set_conversation_agent_text",
        LocalUserVerification,
        Evidence::Any,
        "Changes whether agents can speak on an external channel",
    ),
    fixed(
        "read_channel_resource",
        OperatorCredential,
        Evidence::Any,
        "Reads the operator's channel tree and messages",
    ),
    fixed(
        "write_channel_resource",
        OperatorCredential,
        Evidence::Any,
        "Changes allowlisted resources as the operator, including channel resources and the merge queue",
    ),
    fixed(
        "set_human_base_merge_policy",
        LocalUserVerification,
        Evidence::Any,
        "Changes who must approve base merges",
    ),
    OperatorFloor {
        command: "set_base_merge_authority",
        rule: FloorRule::PerAct {
            min: OperatorCredential,
            max: LocalUserVerification,
            classify: base_merge_authority_floor,
        },
        evidence: Evidence::Any,
        reason: "Letting agents merge releases a gate; reserving merges for the operator adds one",
    },
    fixed(
        "unpark_queue_item",
        OperatorCredential,
        Evidence::Any,
        "Returns a parked item to ordinary queue admission",
    ),
    fixed(
        "unpin_queue_item",
        OperatorCredential,
        Evidence::Any,
        "Removes preferential queue ordering",
    ),
    fixed(
        "start_recipe_execution",
        OperatorCredential,
        Evidence::Any,
        "Starts a recipe on the operator's instruction",
    ),
    fixed(
        "update_pack",
        OperatorCredential,
        Evidence::Any,
        "Updates installed reusable definitions",
    ),
    fixed(
        "voice_cancel_transcription",
        OperatorCredential,
        Evidence::Any,
        "Uses or manages the operator's native voice service",
    ),
    fixed(
        "voice_enable",
        OperatorCredential,
        Evidence::Any,
        "Uses or manages the operator's native voice service",
    ),
    fixed(
        "voice_disable",
        OperatorCredential,
        Evidence::Any,
        "Uses or manages the operator's native voice service",
    ),
    fixed(
        "voice_remove",
        OperatorCredential,
        Evidence::Any,
        "Uses or manages the operator's native voice service",
    ),
    fixed(
        "voice_download_model",
        OperatorCredential,
        Evidence::Any,
        "Uses or manages the operator's native voice service",
    ),
    fixed(
        "voice_set_preferred_model",
        OperatorCredential,
        Evidence::Any,
        "Uses or manages the operator's native voice service",
    ),
    fixed(
        "voice_set_dictation_mode",
        OperatorCredential,
        Evidence::Any,
        "Uses or manages the operator's native voice service",
    ),
    fixed(
        "voice_set_input_device",
        OperatorCredential,
        Evidence::Any,
        "Uses or manages the operator's native voice service",
    ),
    fixed(
        "voice_transcribe_file",
        OperatorCredential,
        Evidence::Any,
        "Uses or manages the operator's native voice service",
    ),
    fixed(
        "voice_stream_start",
        OperatorCredential,
        Evidence::Any,
        "Uses or manages the operator's native voice service",
    ),
    fixed(
        "voice_stream_feed",
        OperatorCredential,
        Evidence::Any,
        "Uses or manages the operator's native voice service",
    ),
    fixed(
        "voice_stream_finish",
        OperatorCredential,
        Evidence::Any,
        "Uses or manages the operator's native voice service",
    ),
    fixed(
        "voice_stream_cancel",
        OperatorCredential,
        Evidence::Any,
        "Uses or manages the operator's native voice service",
    ),
    fixed(
        "accept_operator_request_key_prepare",
        OperatorCredential,
        Evidence::Any,
        "Prepares a challenge; submitting the act still requires proof",
    ),
    fixed(
        "supply_secret_slot_key_prepare",
        OperatorCredential,
        Evidence::Any,
        "Prepares a challenge; submitting the act still requires proof",
    ),
    fixed(
        "secret_store_issue_recovery_code_key_prepare",
        OperatorCredential,
        Evidence::Any,
        "Prepares a challenge; submitting the act still requires proof",
    ),
    fixed("workspace_export_preflight", OperatorCredential, Evidence::Any, "Checks a proposed export destination without writing"),
    fixed("workspace_export_prepare", OperatorCredential, Evidence::Any, "Issues a single-use confirmation for the native export"),
    fixed("workspace_export", LocalUserVerification, Evidence::DeviceOwner, "Copies scrubbed workspace data to the approved local folder"),
    fixed("workspace_reset_preflight", OperatorCredential, Evidence::Any, "Describes the reset plan without changing anything"),
    fixed("workspace_reset_prepare", OperatorCredential, Evidence::Any, "Issues a single-use confirmation over the reviewed reset plan"),
    fixed("workspace_reset", LocalUserVerification, Evidence::DeviceOwner, "Erases this workspace and returns Cairn to a blank slate"),
    fixed("workspace_uninstall_preflight", OperatorCredential, Evidence::Any, "Describes the uninstall plan without changing anything"),
    fixed("workspace_uninstall_prepare", OperatorCredential, Evidence::Any, "Issues a single-use confirmation over the reviewed uninstall plan"),
    fixed("workspace_uninstall", LocalUserVerification, Evidence::DeviceOwner, "Erases this workspace and removes Cairn from this Mac"),
    fixed("workspace_teardown_progress", OperatorCredential, Evidence::Any, "Reads the running teardown's phase progress"),
    fixed(
        "secret_store_reset_key_prepare",
        OperatorCredential,
        Evidence::Any,
        "Prepares a challenge; submitting the act still requires proof",
    ),
    fixed(
        "secret_store_restore_key_prepare",
        OperatorCredential,
        Evidence::Any,
        "Prepares a challenge; submitting the act still requires proof",
    ),
    fixed(
        "security_key_ceremony_cancel",
        OperatorCredential,
        Evidence::Any,
        "Discards an unfinished native key ceremony",
    ),
    fixed(
        "security_key_ceremony_status",
        OperatorCredential,
        Evidence::Any,
        "Checks the outcome of a native key ceremony",
    ),
    fixed(
        "security_keys_list",
        OperatorCredential,
        Evidence::Any,
        "Reads redacted enrollment and journal metadata",
    ),
    fixed(
        "security_keys_prepare_enrollment",
        LocalUserVerification,
        Evidence::DeviceOwner,
        "Enrolling a key creates lasting authority: this Mac's own verification, its enrolled key once one is active",
    ),
    fixed(
        "security_keys_stage_registration",
        OperatorCredential,
        Evidence::Any,
        "Stages a public key for the native enrollment ceremony",
    ),
    fixed(
        "security_keys_finish_enrollment",
        OperatorCredential,
        Evidence::Any,
        "Completes the native ceremony with possession proof",
    ),
    fixed(
        "security_keys_cancel_enrollment",
        OperatorCredential,
        Evidence::Any,
        "Cancels an unfinished native enrollment",
    ),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoteClientScope {
    ProjectCatalog,
    SafeCatalog,
    ProjectSearch,
    NotificationDismissals,
    ProjectRequestList,
    ProjectRequestId(&'static str),
    PostId,
    ReadResource,
    ProjectId(&'static str),
    NewIssue,
    IssueId(&'static str),
    EditedIssue,
    CommentIssue,
    ThreadId(&'static str),
    JobId,
    JobIdKey(&'static str),
    ParentToolUseId,
    ExecutionId,
    NodeStatusSelector,
    RunId(&'static str),
    RunEvent,
    SessionId,
    StoredMedia,
    JobPtySession,
    JobPtySessions,
    ArtifactId,
    QueuedMessageId,
    PromptId,
    ActionRunId,
    ActionRunOwner,
    ActionRunIds,
    Installation,
    PermissionId,
    AgentDefinition,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoteClientEffect {
    Read,
    ViewState,
    WriteRecord,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApprovalPlace {
    RemotePage,
    ConnectionScreen,
    NativeStep,
    NoScreen(&'static str),
}

pub const REMOTE_CLIENT_COMMANDS: &[(&str, RemoteClientScope, RemoteClientEffect)] = {
    use RemoteClientEffect::{Read, ViewState, WriteRecord};
    use RemoteClientScope::*;

    &[
        ("list_projects", ProjectCatalog, Read),
        ("get_keybinds", SafeCatalog, Read),
        ("list_operator_requests", ProjectRequestList, Read),
        ("get_operator_request", ProjectRequestId("id"), Read),
        (
            "decline_operator_request",
            ProjectRequestId("id"),
            WriteRecord,
        ),
        (
            "cancel_operator_request",
            ProjectRequestId("id"),
            WriteRecord,
        ),
        (
            "supply_contribution_fields",
            ProjectRequestId("requestId"),
            WriteRecord,
        ),
        (
            "choose_contribution_stacking",
            ProjectRequestId("requestId"),
            WriteRecord,
        ),
        ("list_labels", SafeCatalog, Read),
        ("get_post", PostId, Read),
        ("read_address", ReadResource, Read),
        ("resolve_reference", ReadResource, Read),
        ("search_content", ProjectSearch, Read),
        ("page_read", ProjectId("projectId"), Read),
        ("page_badge", ProjectId("projectId"), Read),
        ("list_job_transcript_window", JobId, Read),
        ("list_queued_messages", JobId, Read),
        ("get_latest_check_results", ProjectId("projectId"), Read),
        ("get_declared_project_checks", ProjectId("projectId"), Read),
        ("list_threads", ProjectId("projectId"), Read),
        ("get_root_thread_state", ProjectId("projectId"), Read),
        ("list_issues", ProjectId("projectId"), Read),
        ("list_project_home", ProjectId("projectId"), Read),
        ("list_project_headlines", ProjectId("projectId"), Read),
        ("list_project_pages", ProjectId("projectId"), Read),
        ("get_project", ProjectId("id"), Read),
        ("get_issue", IssueId("id"), Read),
        ("list_runs", IssueId("issueId"), Read),
        ("get_thread", ThreadId("id"), Read),
        ("list_jobs_for_thread", ThreadId("threadId"), Read),
        ("list_runs_for_job", JobId, Read),
        ("get_question", PromptId, Read),
        ("get_node_check_results", ActionRunId, Read),
        ("fetch_check_logs", ActionRunId, Read),
        ("resolve_issue_route", ProjectId("projectId"), Read),
        ("resolve_thread_home", ProjectId("projectId"), Read),
        ("list_project_tenets", ProjectId("projectId"), Read),
        ("list_tenet_tree", ProjectId("projectId"), Read),
        ("get_tenet", ProjectId("projectId"), Read),
        ("list_project_posts", ProjectId("projectId"), Read),
        ("get_thread_status_indicators", ProjectId("projectId"), Read),
        ("get_root_thread_status_indicators", ProjectCatalog, Read),
        ("get_issue_status_indicators", ProjectId("projectId"), Read),
        ("list_operator_notifications", ProjectId("projectId"), Read),
        ("list_pr_center", ProjectId("projectId"), Read),
        ("list_comments", IssueId("issueId"), Read),
        ("list_messages", IssueId("issueId"), Read),
        ("list_issue_children", IssueId("issueId"), Read),
        ("list_artifacts_for_issue", IssueId("issueId"), Read),
        ("list_jobs_for_issue", IssueId("issueId"), Read),
        ("list_executions_for_issue", IssueId("issueId"), Read),
        ("get_execution_for_issue", IssueId("issueId"), Read),
        ("list_action_runs_for_issue", IssueId("issueId"), Read),
        (
            "list_condition_evaluations_for_issue",
            IssueId("issueId"),
            Read,
        ),
        ("get_issue_todos", IssueId("issueId"), Read),
        ("get_issue_skyline_summaries", IssueId("issueId"), Read),
        ("get_thread_skyline_summaries", ThreadId("threadId"), Read),
        ("list_artifacts_for_thread", ThreadId("threadId"), Read),
        ("get_job", JobId, Read),
        ("get_run", RunId("id"), Read),
        ("get_run_activity_status", RunId("runId"), Read),
        ("get_pending_prompt", RunId("runId"), Read),
        ("get_event", RunEvent, Read),
        ("last_event_for_session", SessionId, Read),
        ("get_context_token_state", SessionId, Read),
        ("get_session_skyline_delta", SessionId, Read),
        ("read_stored_image", StoredMedia, Read),
        ("read_stored_attachment", StoredMedia, Read),
        ("get_latest_artifact", JobId, Read),
        ("get_artifact", ArtifactId, Read),
        ("list_artifacts", JobIdKey("nodeId"), Read),
        ("list_child_jobs_by_parent", JobIdKey("parentJobId"), Read),
        ("list_child_jobs", ParentToolUseId, Read),
        ("locate_job_event", JobId, Read),
        ("get_call_batch_result", JobId, Read),
        ("get_named_artifact", JobId, Read),
        ("get_head_turn_for_job", JobId, Read),
        ("get_job_todos", JobId, Read),
        ("get_job_todos_by_run", JobId, Read),
        ("list_call_batches", JobId, Read),
        ("get_pending_prompt_for_job", JobId, Read),
        ("get_node_diff", JobId, Read),
        ("get_node_status_indicators", NodeStatusSelector, Read),
        ("get_node_changed_paths", JobId, Read),
        ("get_job_skyline_delta", JobId, Read),
        ("list_job_files", JobId, Read),
        ("read_job_file", JobId, Read),
        ("grep_job_files", JobId, Read),
        ("get_job_terminals", JobId, Read),
        ("get_pty_tail", JobPtySession, Read),
        ("get_pty_buffer", JobPtySession, Read),
        ("get_pty_command_states", JobPtySessions, Read),
        ("get_job_goal_state", JobId, Read),
        ("get_pending_permission_for_job", JobId, Read),
        ("get_job_provider_hold", JobId, Read),
        ("list_jobs_for_execution", ExecutionId, Read),
        ("get_execution_snapshot", ExecutionId, Read),
        ("get_execution_detail", ExecutionId, Read),
        ("list_action_runs_for_execution", ExecutionId, Read),
        ("get_execution_change_summaries", ExecutionId, Read),
        ("get_pr_details", ActionRunId, Read),
        ("fetch_pr_details", ActionRunId, Read),
        ("get_action_run_by_id", ActionRunOwner, Read),
        ("get_pr_data_for_action_runs", ActionRunIds, Read),
        ("get_local_pr_diff", ActionRunId, Read),
        ("get_landing_readiness", ActionRunId, Read),
        ("get_preview_card", ActionRunId, Read),
        ("get_queued_message", JobId, Read),
        ("list_pending_deliveries", JobId, Read),
        ("get_editable_operator_delivery", JobId, Read),
        ("get_pending_operator_replacement", JobId, Read),
        ("enqueue_user_message", JobId, WriteRecord),
        ("replace_operator_delivery", JobId, WriteRecord),
        ("dismiss_operator_replacement", JobId, WriteRecord),
        ("dismiss_pending_delivery", JobId, WriteRecord),
        ("update_queued_message", QueuedMessageId, WriteRecord),
        ("delete_queued_message", QueuedMessageId, WriteRecord),
        ("set_queued_message_delivery", QueuedMessageId, WriteRecord),
        ("mark_artifact_seen", ArtifactId, WriteRecord),
        ("get_settings", SafeCatalog, Read),
        ("approve_job", JobId, WriteRecord),
        ("update_job_status", JobId, WriteRecord),
        ("defer_job", JobId, WriteRecord),
        ("answer_tenet", ProjectId("projectId"), WriteRecord),
        ("create_issue", NewIssue, WriteRecord),
        ("update_issue", EditedIssue, WriteRecord),
        ("create_comment", CommentIssue, WriteRecord),
        ("update_issue_status", IssueId("id"), WriteRecord),
        ("mark_headlines_seen", ThreadId("threadId"), WriteRecord),
        ("mark_thread_viewed", ThreadId("threadId"), ViewState),
        (
            "dismiss_operator_notifications",
            NotificationDismissals,
            ViewState,
        ),
        ("stop_job", JobId, WriteRecord),
        ("stop_run", RunId("runId"), WriteRecord),
        ("set_job_goal_intent", JobId, WriteRecord),
        ("continue_job", JobId, WriteRecord),
        ("resume_job_from_digest", JobId, WriteRecord),
        ("respond_to_prompt", PromptId, WriteRecord),
        ("send_thread_message", ThreadId("threadId"), WriteRecord),
        ("restart_node", ExecutionId, WriteRecord),
        ("merge_pr", ActionRunId, WriteRecord),
    ]
};

pub const REMOTE_APPROVAL_COMMANDS: &[(&str, RemoteClientScope, ApprovalPlace)] = {
    use ApprovalPlace::*;
    use RemoteClientScope::*;

    &[
        (
            "get_fence_accepted_commands",
            ProjectId("projectId"),
            RemotePage,
        ),
        (
            "get_human_base_merge_policy",
            ProjectId("projectId"),
            RemotePage,
        ),
        (
            "get_base_merge_authority",
            ProjectId("projectId"),
            RemotePage,
        ),
        (
            "list_approval_enrollments",
            ProjectId("projectId"),
            RemotePage,
        ),
        ("operator_act_key_prepare", Installation, NativeStep),
        ("operator_act_describe", Installation, NativeStep),
        ("security_key_ceremony_cancel", Installation, NativeStep),
        ("security_key_ceremony_status", Installation, NativeStep),
        ("mac_key_status", Installation, ConnectionScreen),
        ("security_keys_list", Installation, ConnectionScreen),
        (
            "accept_operator_request_key_prepare",
            ProjectRequestId("id"),
            NativeStep,
        ),
        (
            "accept_operator_request",
            ProjectRequestId("id"),
            RemotePage,
        ),
        (
            "supply_secret_slot_key_prepare",
            ProjectRequestId("id"),
            NativeStep,
        ),
        ("supply_secret_slot", ProjectRequestId("id"), RemotePage),
        ("respond_to_permission", PermissionId, RemotePage),
        (
            "set_fence_command_accepted",
            ProjectId("projectId"),
            RemotePage,
        ),
        ("update_execution_agent", ExecutionId, RemotePage),
        (
            "operator_settings_save",
            AgentDefinition,
            NoScreen(AGENT_DEFINITIONS),
        ),
        (
            "set_conversation_agent_text",
            Installation,
            NoScreen(NO_SCREEN_ANYWHERE),
        ),
        (
            "set_human_base_merge_policy",
            ProjectId("projectId"),
            RemotePage,
        ),
        (
            "set_base_merge_authority",
            ProjectId("projectId"),
            RemotePage,
        ),
        ("mint_capacity_grant", Installation, RemotePage),
        ("storage_backup_save", Installation, NoScreen(BACKUPS)),
        ("remote_client_enroll", Installation, ConnectionScreen),
        ("remote_client_list", Installation, ConnectionScreen),
        ("remote_client_revoke", Installation, ConnectionScreen),
        (
            "security_keys_prepare_enrollment",
            Installation,
            ConnectionScreen,
        ),
        (
            "security_keys_stage_registration",
            Installation,
            ConnectionScreen,
        ),
        (
            "security_keys_finish_enrollment",
            Installation,
            ConnectionScreen,
        ),
        (
            "security_keys_cancel_enrollment",
            Installation,
            ConnectionScreen,
        ),
        ("security_keys_revoke", Installation, ConnectionScreen),
        ("mac_key_prepare_enrollment", Installation, ConnectionScreen),
        ("mac_key_prepare_recovery", Installation, ConnectionScreen),
        ("mac_key_finish_enrollment", Installation, ConnectionScreen),
        ("mac_key_remove", Installation, ConnectionScreen),
        (
            "mac_key_cancel_forced_removal",
            Installation,
            ConnectionScreen,
        ),
    ]
};

const AGENT_DEFINITIONS: &str =
    "changing a saved agent's fence needs its whole definition, which devices do not read; widen it for one execution instead";
const BACKUPS: &str =
    "backup settings are not shown on devices; ask an agent to draft the Storage change and approve its card";
const NO_SCREEN_ANYWHERE: &str = "no screen offers it anywhere";

pub const REMOTE_APPROVAL_REFUSALS: &[(&str, &str)] = &[
    (
        "mac_key_request_forced_removal",
        "it rests on a local check the runner cannot verify; recover on the orchestrator's own machine instead",
    ),
    ("storage_backend_save", STORAGE_REVIEW),
    ("storage_destination_save", STORAGE_REVIEW),
    ("storage_destination_remove", STORAGE_REVIEW),
    ("secret_store_issue_recovery_code", SECRET_CUSTODY),
    ("secret_store_configure_backup", SECRET_CUSTODY),
    ("secret_store_restore", SECRET_CUSTODY),
    ("secret_store_reset", SECRET_CUSTODY),
    ("installation_move_approve", HOST_ACT),
    ("workspace_export", HOST_ACT),
    ("workspace_reset", HOST_ACT),
    ("workspace_uninstall", HOST_ACT),
];

const STORAGE_REVIEW: &str =
    "its review checks folders, slots and connections that only the desktop can check";
const SECRET_CUSTODY: &str = "it changes who holds the secret store itself";
const HOST_ACT: &str = "it acts on the orchestrator's own machine";

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum WithheldRemote {
    HardwareBackedDevice,
    SignedApproval,
}

pub struct WithheldCommand {
    pub floor: OperatorFloor,
    pub remote: WithheldRemote,
}

const fn withheld(
    command: &'static str,
    level: VerificationLevel,
    evidence: Evidence,
    remote: WithheldRemote,
    reason: &'static str,
) -> WithheldCommand {
    WithheldCommand {
        floor: fixed(command, level, evidence, reason),
        remote,
    }
}

// WHY: these commands have their authority settled but no handler. They stay out of every live table until box pairing passes the gate in cairn-box-setup-host's README and a separate change gives them one.
pub const WITHHELD_COMMANDS: &[WithheldCommand] = {
    use WithheldRemote::{HardwareBackedDevice, SignedApproval};

    &[
        withheld(
            "box_setup_make_stick",
            OperatorCredential,
            Evidence::Any,
            HardwareBackedDevice,
            "Creates a setup stick's one-use token and returns it once",
        ),
        withheld(
            "box_setup_pair_stick",
            OperatorCredential,
            Evidence::Any,
            HardwareBackedDevice,
            "Pairs with a new box by its setup stick",
        ),
        withheld(
            "box_setup_resume",
            OperatorCredential,
            Evidence::Any,
            HardwareBackedDevice,
            "Reconnects to a paired box by its stored pin",
        ),
        withheld(
            "box_setup_record_removal",
            OperatorCredential,
            Evidence::Any,
            HardwareBackedDevice,
            "Asks for the setup stick to be removed and records the result",
        ),
        withheld(
            "box_setup_cancel",
            OperatorCredential,
            Evidence::Any,
            HardwareBackedDevice,
            "Closes a box setup and retires its token",
        ),
        withheld(
            "box_setup_status",
            OperatorCredential,
            Evidence::Any,
            HardwareBackedDevice,
            "Reads a box setup's progress",
        ),
        withheld(
            "box_setup_prepare_approval",
            OperatorCredential,
            Evidence::Any,
            HardwareBackedDevice,
            "Issues the challenge for an install or join approval without applying it",
        ),
        withheld(
            "box_setup_approve",
            LocalUserVerification,
            Evidence::Signature,
            SignedApproval,
            "Lets a box erase the named disks or join the fleet",
        ),
    ]
};

pub fn remote_approval_scope(command: &str) -> Option<RemoteClientScope> {
    REMOTE_APPROVAL_COMMANDS
        .iter()
        .find(|(declared, _, _)| *declared == command)
        .map(|(_, scope, _)| *scope)
}

pub fn native_client_may_ask(command: &str) -> bool {
    REMOTE_APPROVAL_COMMANDS.iter().any(|(declared, _, place)| {
        *declared == command
            && matches!(
                place,
                ApprovalPlace::ConnectionScreen | ApprovalPlace::NativeStep
            )
    })
}

pub fn page_approvals() -> impl Iterator<Item = &'static str> {
    REMOTE_APPROVAL_COMMANDS
        .iter()
        .filter(|(_, _, place)| *place == ApprovalPlace::RemotePage)
        .map(|(command, _, _)| *command)
}

pub fn remote_approval_refusal(command: &str) -> Option<String> {
    REMOTE_APPROVAL_REFUSALS
        .iter()
        .find(|(declared, _)| *declared == command)
        .map(|(_, reason)| format!("{command} is not available from an enrolled device: {reason}"))
}

pub fn is_permission_refusal(command: &str, args: &Value) -> bool {
    command == "respond_to_permission"
        && args["response"]["behavior"]
            .as_str()
            .and_then(PermissionBehavior::parse)
            .is_some_and(|behavior| {
                matches!(
                    behavior,
                    PermissionBehavior::Deny | PermissionBehavior::Cancel
                )
            })
}

pub fn remote_client_scope(command: &str) -> Option<RemoteClientScope> {
    if let Some(scope) = remote_approval_scope(command) {
        return Some(scope);
    }
    let &(_, scope, effect) = REMOTE_CLIENT_COMMANDS
        .iter()
        .find(|(declared, _, _)| *declared == command)?;
    match declaration(command).map(|entry| entry.rule) {
        None | Some(FloorRule::Fixed(VerificationLevel::OperatorCredential)) => Some(scope),
        Some(FloorRule::ResourceScoped)
            if scope == RemoteClientScope::ReadResource && effect == RemoteClientEffect::Read =>
        {
            Some(scope)
        }
        _ => None,
    }
}

pub fn declaration(command: &str) -> Option<&'static OperatorFloor> {
    OPERATOR_FLOORS
        .iter()
        .find(|entry| entry.command == command)
}

pub fn floor_for(command: &str, args: &Value) -> Option<VerificationLevel> {
    let rule = declaration(command)?.rule;
    Some(match rule {
        FloorRule::Fixed(level) => level,
        FloorRule::ResourceScoped => return None,
        FloorRule::PerAct { classify, .. } => classify(args),
        FloorRule::InForce
            if command == "operator_settings_save" && !is_agent_definition_save(args) =>
        {
            OperatorCredential
        }
        // WHY: The runner resolves the request kind from the stored request, never
        // from these arguments.
        FloorRule::PerRequestKind | FloorRule::InForce => rule.maximum(),
    })
}

pub fn is_agent_definition_save(args: &Value) -> bool {
    match args["command"].as_str() {
        Some(
            "create_agent_config"
            | "update_agent_config"
            | "delete_agent_config"
            | "import_agent_config",
        ) => true,
        Some("copy_config_to_scope" | "reset_config_to_default") => {
            args["args"]["entityType"] == "agent"
        }
        _ => false,
    }
}

pub fn local_verification_refusal(command: &str) -> String {
    let act = match command {
        "respond_to_permission" => "This permission answer",
        "set_fence_command_accepted" => "Adding an accepted fence command",
        "update_execution_agent" => "Widening an execution agent's fence",
        "operator_settings_save" => "Widening an agent definition's fence",
        "accept_operator_request" => "Accepting this request",
        "set_human_base_merge_policy" => "Changing base-merge approval",
        "set_base_merge_authority" => "Letting agents merge into the base branch",
        "set_conversation_agent_text" => "Changing who can send agent text",
        "storage_backend_save" => "Changing where this installation stores its data",
        "storage_backup_save" => "Turning off, thinning or delaying backups",
        "storage_destination_save" => "Adding, moving or thinning a backup destination",
        "storage_destination_remove" => "Stopping backups to a destination",
        "supply_secret_slot" => "Supplying a secret",
        "security_keys_revoke" => "Removing a security key",
        "security_keys_prepare_enrollment" => "Enrolling a security key",
        "mac_key_prepare_enrollment" => "Enrolling this Mac's key",
        "mac_key_remove" => "Removing this Mac's key",
        "mac_key_request_forced_removal" => "Requesting removal of this Mac's key",
        "mac_key_cancel_forced_removal" => "Cancelling the removal of this Mac's key",
        "remote_client_enroll" => "Enrolling a remote device",
        "installation_move_approve" => "Moving this installation to another machine",
        "secret_store_issue_recovery_code" | "secret_store_issue_recovery_code_key_prepare" => {
            "Issuing a secret-store recovery code"
        }
        "secret_store_configure_backup" | "secret_store_configure_backup_key_prepare" => {
            "Configuring sealed secret store backups"
        }
        "secret_store_reset" | "secret_store_reset_key_prepare" => "Resetting the secret store",
        "workspace_export" | "workspace_export_preflight" | "workspace_export_prepare" => {
            "Exporting workspace data"
        }
        "workspace_reset" | "workspace_reset_preflight" | "workspace_reset_prepare" => {
            "Resetting this workspace"
        }
        "workspace_uninstall" | "workspace_uninstall_preflight" | "workspace_uninstall_prepare" => {
            "Uninstalling Cairn"
        }
        "workspace_teardown_progress" => "Reading workspace teardown progress",
        "secret_store_restore" | "secret_store_restore_key_prepare" => "Restoring the secret store",
        other => other,
    };
    let methods = match declaration(command).map(|entry| entry.evidence) {
        Some(Evidence::DeviceOwner) => "Touch ID or the Mac password",
        Some(Evidence::Signature) => "this Mac's enrolled key or an enrolled security key",
        _ => "Touch ID, the Mac password, or an enrolled security key",
    };
    let mut refusal = format!(
        "{act} requires local user verification on top of the operator credential: use {methods} in the macOS desktop. Signing in as an owner or admin supplies an operator credential, not local verification."
    );
    if matches!(
        command,
        "secret_store_restore" | "secret_store_restore_key_prepare"
    ) {
        refusal.push_str(
            " Host-local restore via `cairn secret-store restore` is planned (cairn/8502).",
        );
    }
    refusal
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum PermissionBehavior {
    Allow,
    AllowAll,
    Deny,
    Cancel,
}

impl PermissionBehavior {
    pub fn parse(raw: &str) -> Option<Self> {
        Some(match raw {
            "allow" => Self::Allow,
            "allowAll" => Self::AllowAll,
            "deny" => Self::Deny,
            "cancel" => Self::Cancel,
            _ => return None,
        })
    }
}

fn accepted_fence_command_floor(args: &Value) -> VerificationLevel {
    match args["accepted"].as_bool() {
        Some(false) => OperatorCredential,
        _ => LocalUserVerification,
    }
}

fn base_merge_authority_floor(args: &Value) -> VerificationLevel {
    match args["authority"].as_str() {
        Some("operator") => OperatorCredential,
        _ => LocalUserVerification,
    }
}

fn permission_floor(args: &Value) -> VerificationLevel {
    let response = &args["response"];
    let lifetime = match &response["lifetime"] {
        Value::Null => None,
        Value::String(raw) => match AuthorityLifetimeKind::parse(raw) {
            Ok(lifetime) => Some(lifetime),
            Err(_) => return LocalUserVerification,
        },
        _ => return LocalUserVerification,
    };
    match (
        response["behavior"]
            .as_str()
            .and_then(PermissionBehavior::parse),
        lifetime,
    ) {
        (Some(PermissionBehavior::Deny | PermissionBehavior::Cancel), _)
        | (Some(PermissionBehavior::Allow), None | Some(AuthorityLifetimeKind::Once)) => {
            OperatorCredential
        }
        _ => LocalUserVerification,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_act_that_can_need_local_verification_declares_its_remote_rule() {
        let floored: std::collections::BTreeSet<_> = OPERATOR_FLOORS
            .iter()
            .filter(|entry| entry.rule.maximum() > OperatorCredential)
            .map(|entry| entry.command)
            .collect();
        let approved: std::collections::BTreeSet<_> = REMOTE_APPROVAL_COMMANDS
            .iter()
            .map(|(command, _, _)| *command)
            .collect();
        let refused: std::collections::BTreeSet<_> = REMOTE_APPROVAL_REFUSALS
            .iter()
            .map(|(command, _)| *command)
            .collect();
        assert_eq!(approved.len(), REMOTE_APPROVAL_COMMANDS.len());
        assert_eq!(refused.len(), REMOTE_APPROVAL_REFUSALS.len());
        assert!(approved.is_disjoint(&refused));
        assert_eq!(
            floored,
            approved
                .intersection(&floored)
                .chain(&refused)
                .copied()
                .collect()
        );
        for command in &refused {
            assert_eq!(remote_client_scope(command), None, "{command}");
        }
        for (command, _, _) in REMOTE_CLIENT_COMMANDS {
            assert!(!approved.contains(command), "{command} is declared twice");
        }
    }

    #[test]
    fn a_withheld_command_is_complete_and_in_no_live_table() {
        let mut seen = std::collections::BTreeSet::new();
        for WithheldCommand { floor, remote } in WITHHELD_COMMANDS {
            let command = floor.command;
            assert!(
                seen.insert(command),
                "duplicate withheld command: {command}"
            );
            assert!(!floor.reason.is_empty(), "{command}");
            let signed = floor.rule.maximum() > OperatorCredential;
            assert_eq!(signed, floor.evidence == Evidence::Signature, "{command}");
            assert_eq!(
                signed,
                *remote == WithheldRemote::SignedApproval,
                "{command}"
            );
            assert!(declaration(command).is_none(), "{command}");
            assert!(remote_client_scope(command).is_none(), "{command}");
            assert!(remote_approval_refusal(command).is_none(), "{command}");
        }
    }

    #[test]
    fn remote_operator_admission_is_explicit_and_does_not_inherit_native_authority() {
        let mut declared = std::collections::BTreeSet::new();
        for &(command, scope, effect) in REMOTE_CLIENT_COMMANDS {
            match declaration(command).map(|entry| entry.rule) {
                None | Some(FloorRule::Fixed(OperatorCredential)) => {}
                Some(FloorRule::ResourceScoped) => {
                    assert_eq!(effect, RemoteClientEffect::Read, "{command}");
                    assert_eq!(scope, RemoteClientScope::ReadResource, "{command}");
                }
                Some(_) => {
                    panic!("{command} requires verification unavailable to enrolled devices")
                }
            }
            assert!(
                declared.insert(command),
                "duplicate remote command: {command}"
            );
            assert_eq!(remote_client_scope(command), Some(scope), "{command}");
        }
        assert_eq!(
            remote_client_scope("answer_tenet"),
            Some(RemoteClientScope::ProjectId("projectId"))
        );
        assert_eq!(
            remote_client_scope("mark_headlines_seen"),
            Some(RemoteClientScope::ThreadId("threadId"))
        );
        for command in [
            "accept_operator_request",
            "respond_to_permission",
            "remote_client_enroll",
        ] {
            assert!(!declared.contains(command), "{command}");
            assert!(remote_approval_scope(command).is_some(), "{command}");
        }
        for command in [
            "a_future_command",
            "proceed_operator_request",
            "read_db",
            "inline_page_read",
            "inline_page_save",
            "store_image",
            "store_attachment",
            "create_job_terminal",
            "close_pty",
            "read_channel_resource",
            "write_channel_resource",
            "secret_store_restore",
            "secret_store_configure_backup",
            "secret_store_configure_backup_key_prepare",
            "secret_store_backup_describe",
            "open_path",
            "workspace_reset",
            "workspace_reset_preflight",
            "workspace_reset_prepare",
            "workspace_uninstall",
            "workspace_uninstall_preflight",
            "workspace_uninstall_prepare",
            "workspace_teardown_progress",
        ] {
            assert_eq!(remote_client_scope(command), None, "{command}");
        }
    }
    use serde_json::json;

    #[test]
    fn permission_floor_depends_on_behavior_and_lifetime() {
        for (behavior, lifetime, floor) in [
            ("allow", None, OperatorCredential),
            ("allow", Some("once"), OperatorCredential),
            ("allow", Some("turn"), LocalUserVerification),
            ("allow", Some("session"), LocalUserVerification),
            ("allow", Some("standing"), LocalUserVerification),
            ("allow", Some("unknown"), LocalUserVerification),
            ("allowAll", None, LocalUserVerification),
            ("deny", Some("standing"), OperatorCredential),
            ("cancel", None, OperatorCredential),
            ("unknown", None, LocalUserVerification),
        ] {
            let args = json!({"response": {"behavior": behavior, "lifetime": lifetime}});
            assert_eq!(floor_for("respond_to_permission", &args), Some(floor));
        }
    }

    #[test]
    fn removing_an_accepted_fence_command_never_needs_a_ceremony() {
        for (args, expected) in [
            (json!({"accepted": false}), OperatorCredential),
            (json!({"accepted": true}), LocalUserVerification),
            (json!({"accepted": "false"}), LocalUserVerification),
            (json!({}), LocalUserVerification),
        ] {
            assert_eq!(
                floor_for("set_fence_command_accepted", &args),
                Some(expected)
            );
        }
    }

    #[test]
    fn only_letting_agents_merge_needs_a_ceremony() {
        for (args, expected) in [
            (json!({"authority": "operator"}), OperatorCredential),
            (json!({"authority": "agents"}), LocalUserVerification),
            (json!({"authority": "Operator"}), LocalUserVerification),
            (json!({}), LocalUserVerification),
        ] {
            assert_eq!(floor_for("set_base_merge_authority", &args), Some(expected));
        }
    }

    #[test]
    fn storage_saves_leave_the_floor_to_the_in_force_settings() {
        for command in [
            "storage_backend_save",
            "storage_backup_save",
            "storage_destination_save",
            "storage_destination_remove",
        ] {
            assert!(matches!(
                declaration(command).unwrap().rule,
                FloorRule::InForce
            ));
            assert_eq!(floor_for(command, &json!({})), Some(LocalUserVerification));
            assert!(!local_verification_refusal(command).starts_with(command));
        }
        for command in [
            "storage_settings_status",
            "storage_backend_slots",
            "storage_backend_slot_request",
            "storage_destination_check",
        ] {
            assert_eq!(floor_for(command, &json!({})), Some(OperatorCredential));
        }
    }

    #[test]
    fn only_agent_definition_settings_saves_consult_the_in_force_fence() {
        for (command, args, expected) in [
            ("update_agent_config", json!({}), LocalUserVerification),
            ("delete_agent_config", json!({}), LocalUserVerification),
            (
                "copy_config_to_scope",
                json!({"entityType":"agent"}),
                LocalUserVerification,
            ),
            (
                "reset_config_to_default",
                json!({"entityType":"agent"}),
                LocalUserVerification,
            ),
            (
                "copy_config_to_scope",
                json!({"entityType":"skill"}),
                OperatorCredential,
            ),
            ("upsert_mcp_server", json!({}), OperatorCredential),
        ] {
            let save = json!({"command": command, "args": args});
            assert_eq!(floor_for("operator_settings_save", &save), Some(expected));
        }
    }

    #[test]
    fn a_security_key_cannot_vouch_for_another_key() {
        assert!(!Evidence::DeviceOwner.admits(VerificationMethod::Fido2SecurityKeyUserPresence));
        assert!(Evidence::DeviceOwner.admits(VerificationMethod::DeviceOwnerAuthentication));
        assert!(Evidence::DeviceOwner.admits(VerificationMethod::MacSecureEnclaveUserPresence));
    }

    #[test]
    fn signature_evidence_admits_no_timestamp() {
        for (command, evidence) in [
            ("mac_key_remove", Evidence::Signature),
            ("mac_key_cancel_forced_removal", Evidence::Signature),
            ("mac_key_request_forced_removal", Evidence::DeviceOwner),
            ("workspace_export", Evidence::DeviceOwner),
            ("workspace_reset", Evidence::DeviceOwner),
            ("workspace_uninstall", Evidence::DeviceOwner),
        ] {
            assert!(
                declaration(command).unwrap().evidence == evidence,
                "{command}"
            );
        }
        assert!(!Evidence::Signature.admits(VerificationMethod::DeviceOwnerAuthentication));
        assert!(Evidence::Signature.admits(VerificationMethod::MacSecureEnclaveUserPresence));
        assert!(Evidence::Signature.admits(VerificationMethod::Fido2SecurityKeyUserPresence));
        assert_eq!(
            floor_for("mac_key_status", &json!({})),
            Some(OperatorCredential)
        );
    }
}
