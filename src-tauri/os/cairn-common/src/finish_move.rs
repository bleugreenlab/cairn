use std::future::Future;
use std::path::Path;
use std::time::Duration;

use serde_json::Value;

use crate::installation_move::{
    can_finish, read_record, write_record, BoxOffer, MovePhase, MoveStep, MoveTerms, OtherSide,
    SshDestination, CANNOT_FINISH,
};
use crate::pinned_ssh::{Connection, HostCheck};

const STEP_LIMIT: Duration = Duration::from_secs(10 * 60);
const ARRIVAL_LIMIT: Duration = Duration::from_secs(3 * 60);
const ARRIVAL_POLL: Duration = Duration::from_secs(1);

// WHY: what the operator's own machine does for the move. The packet and the sealed store pass through
// here as values only: no implementation may log them or put them in an argument or a file.
pub trait ThisSide: Sync {
    fn approval(&self) -> impl Future<Output = Result<Option<Value>, String>> + Send;
    fn release(
        &self,
        offer: &BoxOffer,
        confirmation: Value,
    ) -> impl Future<Output = Result<Value, String>> + Send;
    fn stop(&self) -> impl Future<Output = Result<(), String>> + Send;
    fn hand_over(&self) -> impl Future<Output = Result<Value, String>> + Send;
    fn trust(&self, gui_certificate_pin: &str) -> Result<(), String>;
}

pub struct Finishing<'a, T> {
    pub home: &'a Path,
    pub this: &'a T,
    pub ssh_config: Option<&'a Path>,
    pub report: &'a (dyn Fn(MoveStep) + Sync),
}

fn terms(approval: &Value) -> Result<MoveTerms, String> {
    serde_json::from_value(approval["terms"].clone())
        .map_err(|error| format!("The move's approval cannot be read: {error}"))
}

fn bytes(value: &Value) -> Vec<u8> {
    value.to_string().into_bytes()
}

fn parsed(answer: &[u8]) -> Result<Value, String> {
    serde_json::from_slice(answer)
        .map_err(|error| format!("The other machine's answer cannot be read: {error}"))
}

impl<T: ThisSide> Finishing<'_, T> {
    pub async fn run(&self) -> Result<(), String> {
        if !can_finish() {
            return Err(CANNOT_FINISH.into());
        }
        let record = read_record(self.home)?.ok_or("No move is under way on this machine")?;
        let to = record
            .destination
            .ok_or("The move does not say how to reach the other machine")?;
        match record.state {
            MovePhase::Quiet { .. } => self.first(&to).await,
            MovePhase::Released {
                other_side: OtherSide::Started,
                ..
            } => Ok(()),
            MovePhase::Released { .. } => self.again(&to).await,
            _ => Err("This installation is not waiting to finish a move".into()),
        }
    }

    async fn first(&self, to: &SshDestination) -> Result<(), String> {
        let approval = self
            .this
            .approval()
            .await?
            .ok_or("This move has not been approved")?;
        let terms = terms(&approval)?;
        let there = self.connect(to, &terms).await?;
        (self.report)(MoveStep::Confirming);
        let confirmation = parsed(
            &self
                .ask(&there, &terms, &["move", "confirm"], bytes(&approval))
                .await?,
        )?;
        // WHY: without this pin the Mac cannot use the access it reserved, so it is saved while the move
        // can still stop here. The pin comes from the signed approval.
        self.this
            .trust(&terms.offer.gui_certificate_pin)
            .map_err(|error| {
                format!("This Mac could not save the other machine's certificate: {error}")
            })?;
        (self.report)(MoveStep::Releasing);
        let order = self.this.release(&terms.offer, confirmation).await?;
        // WHY: this connection's host was checked against that approval, and no other.
        if order["approval"] != approval {
            return Err(
                "The move was approved again while it was being finished. Try again".into(),
            );
        }
        if let Err(error) = self.this.stop().await {
            log::warn!("The released installation's cairn-orch did not stop yet: {error}");
        }
        self.install(&there, &terms, &order).await?;
        self.start(&there, &terms).await
    }

    async fn again(&self, to: &SshDestination) -> Result<(), String> {
        self.this.stop().await?;
        let order = self.this.hand_over().await?;
        let terms = terms(&order["approval"])?;
        let there = self.connect(to, &terms).await?;
        match self.phase(&there, &terms).await?.as_deref() {
            Some("arrived") => return self.note(OtherSide::Started),
            Some("installed") => self.note(OtherSide::Installed)?,
            _ => self.install(&there, &terms, &order).await?,
        }
        self.start(&there, &terms).await
    }

    async fn connect(&self, to: &SshDestination, terms: &MoveTerms) -> Result<Connection, String> {
        (self.report)(MoveStep::Connecting);
        Connection::open_with(
            to,
            HostCheck::Signed(&terms.ssh_host_key_fingerprints),
            self.ssh_config,
        )
        .await
    }

    async fn ask(
        &self,
        there: &Connection,
        terms: &MoveTerms,
        args: &[&str],
        order: Vec<u8>,
    ) -> Result<Vec<u8>, String> {
        there
            .orch(Some(&terms.target_home), args, order, STEP_LIMIT)
            .await
    }

    async fn install(
        &self,
        there: &Connection,
        terms: &MoveTerms,
        order: &Value,
    ) -> Result<(), String> {
        (self.report)(MoveStep::Installing);
        let installed = parsed(
            &self
                .ask(there, terms, &["move", "install"], bytes(order))
                .await?,
        )?;
        if installed["moveId"] != terms.move_id.as_str() {
            return Err("The other machine answered for a different move".into());
        }
        self.note(OtherSide::Installed)
    }

    async fn start(&self, there: &Connection, terms: &MoveTerms) -> Result<(), String> {
        (self.report)(MoveStep::Starting);
        self.ask(there, terms, &["start"], Vec::new()).await?;
        let arrived = async {
            while self.phase(there, terms).await?.as_deref() != Some("arrived") {
                tokio::time::sleep(ARRIVAL_POLL).await;
            }
            Ok::<(), String>(())
        };
        tokio::time::timeout(ARRIVAL_LIMIT, arrived)
            .await
            .unwrap_or_else(|_| Err("Cairn did not start on the other machine in time".into()))?;
        self.note(OtherSide::Started)
    }

    async fn phase(&self, there: &Connection, terms: &MoveTerms) -> Result<Option<String>, String> {
        let status = parsed(
            &self
                .ask(there, terms, &["move", "status", "--json"], Vec::new())
                .await?,
        )?;
        if status["moveId"] != terms.move_id.as_str() {
            return Err("The other machine no longer takes part in this move".into());
        }
        Ok(status["phase"].as_str().map(str::to_string))
    }

    fn note(&self, now: OtherSide) -> Result<(), String> {
        let mut record = read_record(self.home)?.ok_or("The move's record is gone")?;
        let MovePhase::Released { other_side, .. } = &mut record.state else {
            return Err("The move's record no longer says that the key was released".into());
        };
        *other_side = now;
        write_record(self.home, &record).map_err(|error| {
            format!("The other machine answered, but that could not be recorded here: {error}")
        })
    }
}
