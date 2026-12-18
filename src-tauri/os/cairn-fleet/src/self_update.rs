use crate::rollout::{NoticeKind, OwnerNotice, SelfUpdateDrain};
use cairn_common::executor_protocol::{describe_clock, ResidentProcessKind};
use cairn_common::identity::PrincipalRef;
use cairn_config::drain::{
    AdmissionEffect, DrainOwner, RuntimeDrainContext, RuntimeDrainKind, RuntimeDrainToken,
};
use cairn_config::fleet::FleetConfig;
use std::{collections::HashMap, sync::Mutex};

pub struct SelfUpdateRuntime {
    pub pass: Mutex<()>,
    pub boot_id: String,
    pub tokens: Mutex<HashMap<String, RuntimeDrainToken>>,
}

impl Default for SelfUpdateRuntime {
    fn default() -> Self {
        Self {
            pass: Mutex::new(()),
            boot_id: uuid::Uuid::new_v4().to_string(),
            tokens: Mutex::new(HashMap::new()),
        }
    }
}

fn resident_noun(kind: Option<&ResidentProcessKind>) -> String {
    match kind {
        Some(ResidentProcessKind::Terminal { slug }) => format!("terminal `{slug}`"),
        Some(ResidentProcessKind::Repl { slug }) => format!("REPL `{slug}`"),
        Some(ResidentProcessKind::DevInstance { .. }) => "dev instance".into(),
        _ => "resident process".into(),
    }
}

/// The message for the owner and, for a terminal, the line for its own
/// transcript.
///
/// What happens to a terminal after the restart is measured, not assumed:
/// the directive ends the executor's link before it stops its residents, so
/// no exit reaches the runner, and the returning executor reports the process
/// under a new cell epoch, which the runner settles as lost. Cairn does not
/// start such a terminal again, and the text says so. Whether a REPL or a dev
/// instance is started again belongs to its own lifecycle, so their text
/// claims neither.
pub fn notice_text(notice: &OwnerNotice, uri: Option<&str>) -> (String, Option<String>) {
    let kind = notice.resident.address.kind.as_ref();
    let noun = resident_noun(kind);
    let terminal = matches!(kind, Some(ResidentProcessKind::Terminal { .. }));
    let machine = &notice.name;
    let after = if terminal {
        format!(
            "Cairn does not start it again: restart it once {machine} is back if you still need it"
        )
    } else {
        format!("start it again once {machine} is back if you still need it")
    };
    let link = uri.map(|uri| format!(" ({uri})")).unwrap_or_default();
    match notice.kind {
        NoticeKind::Announced {
            restart_no_earlier_than_unix_ms,
            commands_in_flight,
        } => {
            let commands = match commands_in_flight {
                0 => String::new(),
                1 => ", once the command running there finishes".to_string(),
                count => format!(", once the {count} commands running there finish"),
            };
            let at = describe_clock(restart_no_earlier_than_unix_ms);
            let options = if terminal {
                " Before then you can checkpoint or hand off its work, or stop it yourself (delete the terminal) so the restart does not cut it mid-step."
            } else {
                ""
            };
            (
                format!(
                    "{machine}, where your {noun}{link} runs, restarts to install executor build {} no earlier than {at}{commands}. The restart ends your {noun}; {after}.{options}",
                    notice.build_id
                ),
                terminal.then(|| {
                    format!(
                        "\r\n[Cairn] {machine} restarts for an executor update no earlier than {at}{commands}. This terminal ends then and is not started again.\r\n"
                    )
                }),
            )
        }
        NoticeKind::Ending => (
            format!(
                "{machine} is restarting now to install executor build {}, and your {noun}{link} ends with it; {after}.",
                notice.build_id
            ),
            terminal.then(|| {
                format!(
                    "\r\n[Cairn] {machine} is restarting now for an executor update. This terminal ends with it and is not started again.\r\n"
                )
            }),
        ),
    }
}

/// What a `waitFor` parked on a terminal answers when its machine's restart is
/// announced or begins: the notice itself, as a sentence the agent reads as
/// news rather than as its wait failing.
pub fn terminal_wait_cycling_result(notice: &OwnerNotice, slug: &str, message: &str) -> String {
    match notice.kind {
        NoticeKind::Announced {
            restart_no_earlier_than_unix_ms,
            ..
        } => format!(
            "Your wait on terminal `{slug}` returned early so you can act before its machine restarts: {message} The terminal is still running until then, and you can wait on it again with the same waitFor. (outcome: terminal_cycling; restartNoEarlierThan: {})",
            describe_clock(restart_no_earlier_than_unix_ms)
        ),
        NoticeKind::Ending => format!(
            "Your wait on terminal `{slug}` returned because its machine is restarting now: {message} (outcome: terminal_restarting_now)"
        ),
    }
}

fn self_update_context(hold: &SelfUpdateDrain, boot_id: &str) -> RuntimeDrainContext {
    RuntimeDrainContext {
        kind: RuntimeDrainKind::SelfUpdate,
        operation_id: hold.operation_id.clone(),
        turn_id: hold.operation_id.clone(),
        runner_boot_id: boot_id.to_string(),
        admission_effect: AdmissionEffect::RefuseNewEnvironments,
    }
}

fn self_update_reason(hold: &SelfUpdateDrain) -> String {
    format!(
        "self-update to {}; completion estimate unknown",
        hold.build_id
    )
}

/// Whether [`apply_required_drains`] would leave `records` untouched and
/// return `tokens` again: one remembered token per required hold, each naming
/// a committed record of the same owner, generation, reason and principal
/// (the impose no-op condition), and no other self-update record of this boot
/// standing anywhere. Anything else takes the full serialized write.
pub fn holds_exact(
    records: &HashMap<String, Vec<cairn_config::drain::DrainRecord>>,
    required: &[SelfUpdateDrain],
    boot_id: &str,
    principal: &PrincipalRef,
    tokens: &HashMap<String, RuntimeDrainToken>,
) -> bool {
    if tokens.len() != required.len() {
        return false;
    }
    let held = required.iter().all(|hold| {
        let Some(token) = tokens.get(&hold.executor_id) else {
            return false;
        };
        let context = self_update_context(hold, boot_id);
        token.context == context
            && token.drain_key == FleetConfig::drain_key(&hold.executor_id)
            && records.get(&hold.executor_id).is_some_and(|records| {
                records.iter().any(|record| {
                    record.owner
                        == DrainOwner::Runtime {
                            context: context.clone(),
                        }
                        && record.generation == token.generation
                        && record.reason == self_update_reason(hold)
                        && record.imposed_by() == Some(principal)
                })
            })
    });
    held && records.iter().all(|(executor_id, records)| {
        records.iter().all(|record| match &record.owner {
            DrainOwner::Runtime { context }
                if context.kind == RuntimeDrainKind::SelfUpdate
                    && context.runner_boot_id == boot_id =>
            {
                tokens.get(executor_id).is_some_and(|token| {
                    token.context == *context && token.generation == record.generation
                })
            }
            _ => true,
        })
    })
}

/// A new runner has no applied rollout turns. Retire only exact prior-boot
/// self-update tokens before resuming; other runtime kinds are not ours.
pub fn recover_orphans(config: &mut FleetConfig, boot_id: &str) -> Result<(), String> {
    for (executor_id, records) in config.drain_records_executor_ids() {
        for record in records {
            let DrainOwner::Runtime { context } = record.owner else {
                continue;
            };
            if context.kind == RuntimeDrainKind::SelfUpdate && context.runner_boot_id != boot_id {
                config.drains.release_runtime(&RuntimeDrainToken {
                    drain_key: FleetConfig::drain_key(&executor_id).to_string(),
                    executor_id: executor_id.clone(),
                    context,
                    generation: record.generation,
                })?;
            }
        }
    }
    Ok(())
}

pub fn apply_required_drains(
    config: &mut FleetConfig,
    required: &[SelfUpdateDrain],
    boot_id: &str,
    principal: &PrincipalRef,
    now_unix_ms: i64,
    tokens: &HashMap<String, RuntimeDrainToken>,
) -> Result<HashMap<String, RuntimeDrainToken>, String> {
    // Compare every remembered token before making any change. In particular,
    // replacement of this runtime's own record is not permission to clear it.
    for token in tokens.values() {
        let current = config
            .drains
            .records(&token.executor_id)
            .into_iter()
            .find(|record| {
                record.owner
                    == DrainOwner::Runtime {
                        context: token.context.clone(),
                    }
            });
        if current.is_some_and(|record| record.generation != token.generation) {
            return Err(format!(
                "self-update drain token for {} was replaced; no rollout effect applied",
                token.executor_id
            ));
        }
    }
    for token in tokens.values() {
        if !required.iter().any(|hold| {
            hold.executor_id == token.executor_id && hold.operation_id == token.context.operation_id
        }) {
            config.drains.release_runtime(token)?;
        }
    }
    let mut next = HashMap::new();
    for hold in required {
        let token = config.drains.impose_runtime(
            &hold.executor_id,
            self_update_context(hold, boot_id),
            principal,
            &self_update_reason(hold),
            &[],
            now_unix_ms,
        )?;
        next.insert(hold.executor_id.clone(), token);
    }
    Ok(next)
}
