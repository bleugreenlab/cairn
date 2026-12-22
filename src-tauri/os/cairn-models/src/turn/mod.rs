mod family;
mod host;

pub use family::{ChatFamily, MessagesFamily, ProtocolFamily, ResponsesFamily};
pub use host::{FamilyTurn, Reroute, ToolDispatch, TurnEffects};

use crate::wire::{Generation, TurnToolCall, TurnUsage};
use serde_json::Value;
use std::sync::atomic::{AtomicBool, Ordering};

pub const MAX_TOOL_ITERATIONS: usize = 200;

pub const MAX_MALFORMED_TOOL_CALL_RECOVERIES: usize = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SuspendKind {
    Prompt,
    DelegatedTask,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TurnExit {
    Completed,
    Cancelled,
    Suspended(SuspendKind),
}

#[derive(Clone, Copy, Default)]
pub struct GenerationMeta<'a> {
    pub usage: Option<&'a TurnUsage>,
    pub generation_id: Option<&'a str>,
    pub model: Option<&'a str>,
    pub total_cost: Option<f64>,
}

pub struct HttpTurnConfig<'a> {
    pub backend_name: &'a str,
    pub model: &'a str,
    pub has_output_schema: bool,
}

pub trait HttpTurnHost {
    fn post_generation(&mut self) -> Result<Generation<()>, String>;
    fn context_snapshot(&mut self, usage: &TurnUsage);
    fn assistant_message(&mut self, text: &str, meta: GenerationMeta<'_>) -> Result<(), String>;
    fn assistant_tool_calls(
        &mut self,
        text: &str,
        calls: &[TurnToolCall],
        meta: GenerationMeta<'_>,
        reasoning: Option<&Value>,
    ) -> Result<(), String>;
    fn success_result(&mut self, meta: GenerationMeta<'_>) -> Result<(), String>;
    fn execute_tool(
        &mut self,
        call: &TurnToolCall,
        truncated: bool,
    ) -> Result<Option<SuspendKind>, String>;
    fn skipped_tool_result(&mut self, call_id: &str) -> Result<(), String>;
    fn terminal_tool_armed(&self) -> bool;
    fn capture_final_output(&mut self, text: &str);
}

pub fn run_turn(
    host: &mut dyn HttpTurnHost,
    config: HttpTurnConfig<'_>,
    cancel: &AtomicBool,
) -> Result<TurnExit, String> {
    let mut exact_cost = None;
    let mut malformed_in_a_row = 0;
    for _ in 0..MAX_TOOL_ITERATIONS {
        if cancel.load(Ordering::SeqCst) {
            return Ok(TurnExit::Cancelled);
        }
        let generation = match host.post_generation() {
            Ok(generation) => generation,
            Err(_) if cancel.load(Ordering::SeqCst) => return Ok(TurnExit::Cancelled),
            Err(error) => return Err(error),
        };
        if cancel.load(Ordering::SeqCst) {
            return Ok(TurnExit::Cancelled);
        }
        let Generation {
            assistant_message: (),
            assistant_text,
            tool_calls,
            reasoning_details,
            usage,
            finish_reason,
            generation_id,
            response_model,
            streamed_text,
            malformed_tool_call,
        } = generation;
        let truncated = finish_reason.as_deref() == Some("length");
        if let Some(cost) = usage.as_ref().and_then(|usage| usage.cost) {
            exact_cost = Some(exact_cost.unwrap_or(0.0) + cost);
        }
        if let Some(usage) = usage.as_ref() {
            host.context_snapshot(usage);
        }
        if truncated {
            log::warn!(
                "{} generation truncated (finish_reason=length) model={} tool={}",
                config.backend_name,
                config.model,
                tool_calls
                    .last()
                    .map(|call| call.name.as_str())
                    .unwrap_or("<none>")
            );
        }
        let meta = GenerationMeta {
            usage: usage.as_ref(),
            generation_id: generation_id.as_deref(),
            model: response_model.as_deref(),
            total_cost: exact_cost,
        };
        if let Some(error) = &malformed_tool_call {
            malformed_in_a_row += 1;
            if malformed_in_a_row > MAX_MALFORMED_TOOL_CALL_RECOVERIES {
                return Err(format!(
                    "{} produced malformed tool calls in {malformed_in_a_row} generations in a row, so the turn stopped. Last error: {error}",
                    config.model
                ));
            }
            log::warn!(
                "{} ignored a malformed tool call and continues the turn ({malformed_in_a_row} in a row, {} complete calls kept) model={}: {error}",
                config.backend_name,
                tool_calls.len(),
                config.model
            );
        } else {
            malformed_in_a_row = 0;
        }
        if tool_calls.is_empty() {
            if !assistant_text.is_empty() && !streamed_text {
                host.assistant_message(&assistant_text, meta)?;
            }
            if malformed_tool_call.is_some() {
                continue;
            }
            host.success_result(meta)?;
            if config.has_output_schema && !assistant_text.is_empty() {
                host.capture_final_output(&assistant_text);
            }
            return Ok(TurnExit::Completed);
        }
        host.assistant_tool_calls(
            if streamed_text { "" } else { &assistant_text },
            &tool_calls,
            GenerationMeta {
                usage: tool_call_usage(streamed_text, usage.as_ref()),
                ..meta
            },
            reasoning_details.as_ref(),
        )?;
        for (index, call) in tool_calls.iter().enumerate() {
            if let Some(kind) =
                host.execute_tool(call, truncated && index + 1 == tool_calls.len())?
            {
                for skipped in tool_calls.iter().skip(index + 1) {
                    host.skipped_tool_result(&skipped.id)?;
                }
                return Ok(TurnExit::Suspended(kind));
            }
        }
        if host.terminal_tool_armed() {
            host.success_result(meta)?;
            return Ok(TurnExit::Completed);
        }
        if cancel.load(Ordering::SeqCst) {
            return Ok(TurnExit::Cancelled);
        }
    }
    let meta = GenerationMeta {
        total_cost: exact_cost,
        ..GenerationMeta::default()
    };
    host.assistant_message(&format!("Reached the per-turn tool-iteration budget ({MAX_TOOL_ITERATIONS}); finalizing this turn."), meta)?;
    host.success_result(meta)?;
    Ok(TurnExit::Completed)
}

// WHY: a streamed generation's usage is already on its finalized streamed message; attaching it here double-counts.
pub fn tool_call_usage(streamed_text: bool, usage: Option<&TurnUsage>) -> Option<&TurnUsage> {
    if streamed_text {
        None
    } else {
        usage
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::collections::VecDeque;

    #[derive(Default)]
    struct Host {
        generations: VecDeque<Generation<()>>,
        trace: RefCell<Vec<String>>,
        suspend: Option<SuspendKind>,
        terminal: bool,
        fail_persist: bool,
    }
    impl Host {
        fn record(&self, value: impl Into<String>) {
            self.trace.borrow_mut().push(value.into());
        }
    }
    impl HttpTurnHost for Host {
        fn post_generation(&mut self) -> Result<Generation<()>, String> {
            self.record("post");
            self.generations
                .pop_front()
                .ok_or_else(|| "unexpected extra request".into())
        }
        fn context_snapshot(&mut self, _: &TurnUsage) {
            self.record("usage");
        }
        fn assistant_message(&mut self, _: &str, _: GenerationMeta<'_>) -> Result<(), String> {
            self.record("assistant");
            if self.fail_persist {
                Err("transcript unavailable".into())
            } else {
                Ok(())
            }
        }
        fn assistant_tool_calls(
            &mut self,
            _: &str,
            _: &[TurnToolCall],
            meta: GenerationMeta<'_>,
            _: Option<&Value>,
        ) -> Result<(), String> {
            self.record(if meta.usage.is_some() {
                "calls-with-usage"
            } else {
                "calls"
            });
            Ok(())
        }
        fn success_result(&mut self, _: GenerationMeta<'_>) -> Result<(), String> {
            self.record("success");
            Ok(())
        }
        fn execute_tool(
            &mut self,
            call: &TurnToolCall,
            truncated: bool,
        ) -> Result<Option<SuspendKind>, String> {
            self.record(format!("execute:{}:{truncated}", call.id));
            Ok(self.suspend.take())
        }
        fn skipped_tool_result(&mut self, id: &str) -> Result<(), String> {
            self.record(format!("skip:{id}"));
            Ok(())
        }
        fn terminal_tool_armed(&self) -> bool {
            self.terminal
        }
        fn capture_final_output(&mut self, _: &str) {
            self.record("capture");
        }
    }
    fn generation(calls: usize) -> Generation<()> {
        Generation {
            assistant_message: (),
            assistant_text: "final answer".into(),
            tool_calls: (0..calls)
                .map(|n| TurnToolCall {
                    id: n.to_string(),
                    name: "read".into(),
                    arguments: "{}".into(),
                })
                .collect(),
            reasoning_details: None,
            usage: None,
            finish_reason: None,
            generation_id: None,
            response_model: None,
            streamed_text: false,
            malformed_tool_call: None,
        }
    }
    fn drive(host: &mut Host, cancelled: bool) -> Result<TurnExit, String> {
        run_turn(
            host,
            HttpTurnConfig {
                backend_name: "fixture",
                model: "fixture",
                has_output_schema: true,
            },
            &AtomicBool::new(cancelled),
        )
    }
    #[test]
    fn completed_generation_persists_before_structured_capture() {
        let mut host = Host {
            generations: [generation(0)].into(),
            ..Host::default()
        };
        assert_eq!(drive(&mut host, false).unwrap(), TurnExit::Completed);
        assert_eq!(
            *host.trace.borrow(),
            ["post", "assistant", "success", "capture"]
        );
    }
    #[test]
    fn persistence_failure_never_reports_success_or_captures_output() {
        let mut host = Host {
            generations: [generation(0)].into(),
            fail_persist: true,
            ..Host::default()
        };
        assert_eq!(
            drive(&mut host, false).unwrap_err(),
            "transcript unavailable"
        );
        assert_eq!(*host.trace.borrow(), ["post", "assistant"]);
    }
    #[test]
    fn suspension_pairs_unexecuted_calls_without_reporting_success() {
        let mut host = Host {
            generations: [generation(3)].into(),
            suspend: Some(SuspendKind::DelegatedTask),
            ..Host::default()
        };
        assert_eq!(
            drive(&mut host, false).unwrap(),
            TurnExit::Suspended(SuspendKind::DelegatedTask)
        );
        assert_eq!(
            *host.trace.borrow(),
            ["post", "calls", "execute:0:false", "skip:1", "skip:2"]
        );
    }
    #[test]
    fn only_last_call_in_length_capped_generation_is_suspected_truncated() {
        let mut first = generation(2);
        first.finish_reason = Some("length".into());
        let mut host = Host {
            generations: [first].into(),
            terminal: true,
            ..Host::default()
        };
        assert_eq!(drive(&mut host, false).unwrap(), TurnExit::Completed);
        assert_eq!(
            *host.trace.borrow(),
            [
                "post",
                "calls",
                "execute:0:false",
                "execute:1:true",
                "success"
            ]
        );
    }
    #[test]
    fn cancellation_prevents_even_the_first_request() {
        let mut host = Host::default();
        assert_eq!(drive(&mut host, true).unwrap(), TurnExit::Cancelled);
        assert!(host.trace.borrow().is_empty());
    }
}
