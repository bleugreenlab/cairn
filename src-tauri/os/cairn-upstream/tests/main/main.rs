use std::sync::Arc;

use cairn_core::internal::surface_testing::{install_surface_ports, tripwires};
use cairn_core::internal::SurfacePorts;

ctor::declarative::ctor! {
    #[ctor(unsafe)]
    fn seal_test_process() {
        cairn_common::test_seal::seal_process();
        cairn_checkenv::install_test_identity();
        install_surface_ports(SurfacePorts {
            upstream: Arc::new(cairn_upstream::UpstreamHost),
            ..tripwires()
        });
    }
}

#[cfg(unix)]
mod cut_filing;
#[cfg(unix)]
mod cut_publishing;
mod ledger;
mod open_card;
#[cfg(unix)]
mod open_lifecycle;
#[cfg(unix)]
mod opening;
mod parked;
#[cfg(unix)]
mod stewardship;
mod supply;
#[cfg(unix)]
mod support;
