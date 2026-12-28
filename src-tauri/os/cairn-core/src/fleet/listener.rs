use super::Fleet;
use super::NodeScratchEvent;
use crate::fleet::*;
use cairn_common::executor_protocol::ExecutorMessage;
#[cfg(any(test, feature = "test-utils"))]
use cairn_config::fleet::COLOCATED_EXECUTOR_ID;
#[cfg(any(test, feature = "test-utils"))]
use tokio::sync::mpsc;

pub use cairn_fleet::enrollment::{
    ExecutorDisconnectOrigin, ExecutorHello, LinkRemediation, LinkStallBounds, LinkStallCause,
    ListenerRotationControl, ListenerRotationPendingMachine, ListenerRotationStatus,
    StalledLinkAbandonment,
};

pub trait ListenerFleetExt {
    fn attach_executor(&self, sender: mpsc::UnboundedSender<ExecutorMessage>) -> u64;
    #[cfg(any(test, feature = "test-utils"))]
    fn attach_executor_ending_output(&self, sender: mpsc::UnboundedSender<ExecutorMessage>) -> u64;
    #[cfg(any(test, feature = "test-utils"))]
    fn attach_executor_with_toolchains(
        &self,
        sender: mpsc::UnboundedSender<ExecutorMessage>,
        toolchains: &[&str],
    ) -> u64;
    fn attach_advertised_executor(
        &self,
        hello: ExecutorHello,
        sender: mpsc::UnboundedSender<ExecutorMessage>,
        colocated: bool,
    ) -> Result<u64, String>;
    fn disconnect_advertised_executor(&self, executor_id: &str, generation: u64) -> bool;
    fn disconnect_advertised_executor_with_origin(
        &self,
        executor_id: &str,
        generation: u64,
        origin: ExecutorDisconnectOrigin,
    ) -> bool;
}

impl ListenerFleetExt for Fleet {
    fn attach_executor(&self, sender: mpsc::UnboundedSender<ExecutorMessage>) -> u64 {
        self.attach_colocated_advertising(sender, Vec::new())
    }

    #[cfg(any(test, feature = "test-utils"))]
    fn attach_executor_ending_output(&self, sender: mpsc::UnboundedSender<ExecutorMessage>) -> u64 {
        let generation = self.attach_executor(sender);
        if let Some(connection) = self.lock_connections().get_mut(COLOCATED_EXECUTOR_ID) {
            connection
                .advertisement
                .make_mut()
                .capabilities
                .resident_output_end = true;
        }
        generation
    }

    #[cfg(any(test, feature = "test-utils"))]
    fn attach_executor_with_toolchains(
        &self,
        sender: mpsc::UnboundedSender<ExecutorMessage>,
        toolchains: &[&str],
    ) -> u64 {
        let generation = self.attach_colocated_advertising(
            sender,
            toolchains.iter().map(|name| name.to_string()).collect(),
        );
        if let Some(connection) = self.lock_connections().get_mut(COLOCATED_EXECUTOR_ID) {
            connection
                .advertisement
                .make_mut()
                .capabilities
                .service_recovery = true;
        }
        generation
    }

    fn attach_advertised_executor(
        &self,
        hello: ExecutorHello,
        sender: mpsc::UnboundedSender<ExecutorMessage>,
        colocated: bool,
    ) -> Result<u64, String> {
        use cairn_fleet::enrollment::AttachmentEvent;

        self.attach_advertised_executor_observed(
            hello,
            sender,
            colocated,
            |AttachmentEvent::AdvertisedScratches {
                 executor_id,
                 generation,
                 replicas,
             }| {
                self.emit_node_scratch_event(NodeScratchEvent::Advertised {
                    executor_id: executor_id.into(),
                    generation,
                    replicas,
                });
            },
            |id| self.windows_publisher_facts_posted(id),
        )
    }

    fn disconnect_advertised_executor(&self, executor_id: &str, generation: u64) -> bool {
        self.disconnect_advertised_executor_with_origin(
            executor_id,
            generation,
            ExecutorDisconnectOrigin::PeerOrIo,
        )
    }

    fn disconnect_advertised_executor_with_origin(
        &self,
        executor_id: &str,
        generation: u64,
        origin: ExecutorDisconnectOrigin,
    ) -> bool {
        FleetRuntime::disconnect_executor_observed(self, executor_id, generation, origin, || {
            self.windows_publisher_facts_posted(executor_id)
        })
    }
}

pub(crate) trait ListenerFleetInternal {
    fn attach_colocated_advertising(
        &self,
        sender: mpsc::UnboundedSender<ExecutorMessage>,
        toolchains: Vec<String>,
    ) -> u64;
}

impl ListenerFleetInternal for Fleet {
    fn attach_colocated_advertising(
        &self,
        sender: mpsc::UnboundedSender<ExecutorMessage>,
        toolchains: Vec<String>,
    ) -> u64 {
        self.attach_advertised_executor(ExecutorHello::colocated(toolchains), sender, true)
            .expect("a colocated attach places no listener rotation hold and cannot fail")
    }
}
