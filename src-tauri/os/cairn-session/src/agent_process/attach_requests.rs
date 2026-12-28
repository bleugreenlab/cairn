use super::process::ProcessTurnOwner;
use crossbeam_channel::{bounded, Receiver, RecvTimeoutError, Sender, TrySendError};
use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

pub struct AttachRequest {
    pub owner: ProcessTurnOwner,
    pub provider_turn: String,
    pub attached: Sender<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttachAnswer {
    Attached,
    NotAttached,
    NoAnswer,
    NoReader,
}

#[derive(Default)]
pub struct AttachRequests {
    readers: Mutex<HashMap<String, Sender<AttachRequest>>>,
}

impl AttachRequests {
    fn readers(&self) -> MutexGuard<'_, HashMap<String, Sender<AttachRequest>>> {
        self.readers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn listen(&self, run_id: &str) -> (Sender<AttachRequest>, Receiver<AttachRequest>) {
        let (requests, received) = bounded(1);
        self.readers().insert(run_id.to_string(), requests.clone());
        (requests, received)
    }

    pub fn unlisten(&self, run_id: &str, requests: &Sender<AttachRequest>) {
        let mut readers = self.readers();
        if readers
            .get(run_id)
            .is_some_and(|reader| reader.same_channel(requests))
        {
            readers.remove(run_id);
        }
    }

    pub fn ask(
        &self,
        owner: &ProcessTurnOwner,
        provider_turn: &str,
        within: Duration,
    ) -> AttachAnswer {
        let reader = self.readers().get(owner.run_id()).cloned();
        let Some(reader) = reader else {
            return AttachAnswer::NoReader;
        };
        let (attached, answer) = bounded(1);
        match reader.try_send(AttachRequest {
            owner: owner.clone(),
            provider_turn: provider_turn.to_string(),
            attached,
        }) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => return AttachAnswer::NoAnswer,
            Err(TrySendError::Disconnected(_)) => return AttachAnswer::NoReader,
        }
        match answer.recv_timeout(within) {
            Ok(true) => AttachAnswer::Attached,
            Ok(false) => AttachAnswer::NotAttached,
            Err(RecvTimeoutError::Timeout) => AttachAnswer::NoAnswer,
            Err(RecvTimeoutError::Disconnected) => AttachAnswer::NoReader,
        }
    }
}
