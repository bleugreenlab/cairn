use cairn_common::executor_protocol::{CellOwnerRef, ExecutingCellRequest};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MachineOccupancy {
    Idle,
    Predicted(OccupancyForecast),
    Unforecastable,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OccupancyForecast {
    pub relief_ms: u64,
    pub blocking: String,
    pub occupant_count: usize,
}

impl MachineOccupancy {
    pub fn read(executing: &[ExecutingCellRequest], predicted_relief_ms: Option<u64>) -> Self {
        if executing.is_empty() {
            return Self::Idle;
        }
        let Some(relief_ms) = predicted_relief_ms else {
            return Self::Unforecastable;
        };
        let blocking = executing
            .iter()
            .min_by_key(|occupant| occupant.started_at_unix_ms)
            .map(describe_occupant)
            .unwrap_or_else(|| "work on this machine".to_string());
        Self::Predicted(OccupancyForecast {
            relief_ms,
            blocking,
            occupant_count: executing.len(),
        })
    }

    pub fn or_earlier(self, other: Self) -> Self {
        match (self, other) {
            (Self::Idle, _) | (_, Self::Idle) => Self::Idle,
            (Self::Predicted(mine), Self::Predicted(theirs)) => {
                Self::Predicted(if theirs.relief_ms < mine.relief_ms {
                    theirs
                } else {
                    mine
                })
            }
            (Self::Predicted(only), _) | (_, Self::Predicted(only)) => Self::Predicted(only),
            _ => Self::Unforecastable,
        }
    }
}

fn describe_occupant(occupant: &ExecutingCellRequest) -> String {
    let command = occupant.command.trim();
    match (occupant.owner.as_ref().and_then(describe_owner), command) {
        (Some(owner), "") => owner,
        (Some(owner), command) => format!("{owner}'s {command}"),
        (None, "") => "an unattributed cell".to_string(),
        (None, command) => command.to_string(),
    }
}

pub fn describe_owner(owner: &CellOwnerRef) -> Option<String> {
    match (owner.project_key.as_deref(), owner.issue_number) {
        (Some(key), Some(number)) => Some(format!("{key}-{number}")),
        (Some(key), None) => Some(key.to_string()),
        _ => owner.node_kind.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::executor_protocol::{CellCommandClass, LearnedResourceEstimate};

    const NOW: u64 = 1_785_000_000_000;

    fn occupant(command: &str, started_ago_ms: u64, upper_ms: Option<u64>) -> ExecutingCellRequest {
        ExecutingCellRequest {
            executor_id: String::new(),
            cell_id: "cell".into(),
            request_id: "request".into(),
            attempt_id: "attempt".into(),
            owner: Some(CellOwnerRef {
                project_id: "project".into(),
                project_key: Some("cairn".into()),
                issue_number: Some(3414),
                job_id: None,
                execution_seq: None,
                node_kind: Some("builder".into()),
            }),
            command_class: CellCommandClass::CargoTest,
            command: command.into(),
            started_at_unix_ms: NOW - started_ago_ms,
            process_ids: Vec::new(),
            priority: None,
            subscriber_count: 1,
            resource_reservation: Default::default(),
            command_resource_identity: None,
            learned_estimate: upper_ms.map(|upper_duration_ms| LearnedResourceEstimate {
                sample_count: 12,
                upper_duration_ms: Some(upper_duration_ms),
                upper_peak_rss_bytes: None,
                upper_disk_growth_bytes: None,
            }),
            live_usage: None,
            build_jobs: None,
            adopted: None,
            memory_phase: None,
            standalone: false,
        }
    }

    #[test]
    fn a_posted_relief_time_describes_the_machine_that_reported_it() {
        let occupancy = MachineOccupancy::read(
            &[
                occupant("rust-tests", 60_000, Some(300_000)),
                occupant("rust-fmt", 1_000, Some(5_000)),
            ],
            Some(240_000),
        );
        let MachineOccupancy::Predicted(forecast) = occupancy else {
            panic!("a machine that posted a relief time is forecastable");
        };
        assert_eq!(forecast.relief_ms, 240_000);
        assert_eq!(forecast.occupant_count, 2);
    }

    #[test]
    fn a_machine_that_predicts_nothing_is_unforecastable_rather_than_guessed_at() {
        assert_eq!(
            MachineOccupancy::read(
                &[
                    occupant("rust-tests", 60_000, Some(300_000)),
                    occupant("an agent's terminal", 1_000, None),
                ],
                None,
            ),
            MachineOccupancy::Unforecastable
        );
    }

    #[test]
    fn a_machine_running_none_of_cairns_work_is_idle_rather_than_unforecastable() {
        assert_eq!(MachineOccupancy::read(&[], None), MachineOccupancy::Idle);
    }

    #[test]
    fn combining_machines_takes_the_earliest_thing_actually_known() {
        let soon = MachineOccupancy::read(&[occupant("rust-fmt", 1_000, Some(5_000))], Some(4_000));
        let later =
            MachineOccupancy::read(&[occupant("rust-tests", 0, Some(300_000))], Some(300_000));
        let MachineOccupancy::Predicted(forecast) = soon.clone().or_earlier(later.clone()) else {
            panic!("two predictions combine into a prediction");
        };
        assert_eq!(forecast.relief_ms, 4_000);

        let MachineOccupancy::Predicted(forecast) =
            later.clone().or_earlier(MachineOccupancy::Unforecastable)
        else {
            panic!("an unforecastable peer does not erase a real prediction");
        };
        assert_eq!(forecast.relief_ms, 300_000);

        assert_eq!(
            soon.or_earlier(MachineOccupancy::Idle),
            MachineOccupancy::Idle,
            "a refusal taken while some usable machine was empty was not caused by occupancy"
        );
        assert_eq!(
            MachineOccupancy::Unforecastable.or_earlier(MachineOccupancy::Unforecastable),
            MachineOccupancy::Unforecastable
        );
    }
}
