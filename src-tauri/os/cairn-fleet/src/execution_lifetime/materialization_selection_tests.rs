use super::*;
use crate::runtime::FleetRuntime;
use crate::testing::{dev_instance_request, fleet_entry_at, materialization_read_cell};
use cairn_common::executor_protocol::{
    MaterializationReadFailureKind, ResidencyFence, ResidencyHolder,
};
use std::sync::Arc;

fn connection() -> crate::connection::ExecutorConnectionState {
    fleet_entry_at("executor", "macos", 0, &[], 1_000_000_000).1
}

#[test]
fn materialization_read_selection_is_stable_across_snapshot_order() {
    let repository = dev_instance_request("identity").repository.identity();
    let select = |reverse: bool| {
        let pool = FleetRuntime::<()>::default().open_admission_for_test();
        let mut connection = connection();
        Arc::make_mut(&mut connection.snapshot).cells = vec![
            materialization_read_cell("cell-b", "job"),
            materialization_read_cell("cell-a", "job"),
        ];
        if reverse {
            Arc::make_mut(&mut connection.snapshot).cells.reverse();
        }
        pool.connections
            .lock()
            .insert("executor".into(), connection);
        pool.select_materialization_read_candidate("run", "job", "p", &repository, "base")
            .unwrap()
            .cell_id
    };
    assert_eq!(select(false), "cell-a");
    assert_eq!(select(true), "cell-a");
}

#[test]
fn materialization_read_selection_rejects_owner_mismatch() {
    let pool = FleetRuntime::<()>::default().open_admission_for_test();
    let mut connection = connection();
    Arc::make_mut(&mut connection.snapshot).cells =
        vec![materialization_read_cell("cell", "different-job")];
    let repository = dev_instance_request("identity").repository.identity();
    pool.connections
        .lock()
        .insert("executor".into(), connection);
    assert!(matches!(
        pool.select_materialization_read_candidate("run", "job", "p", &repository, "base"),
        Err(MaterializationReadFailureKind::NoActiveMaterializationLease)
    ));
}

fn same_id_cell_in_other_project(
    held_by: Option<&str>,
) -> cairn_common::executor_protocol::PersistentCellState {
    let mut cell = materialization_read_cell("slot-1", held_by.unwrap_or("idle"));
    cell.project_id = "other".into();
    match held_by {
        Some(_) => {
            cell.residency.as_mut().unwrap().incarnation_id = "incarnation-other".into();
        }
        None => {
            cell.lifecycle = cairn_common::executor_protocol::PersistentCellLifecycle::Idle;
            cell.residency = None;
        }
    }
    cell
}

fn select_with_colliding_cell(
    colliding: cairn_common::executor_protocol::PersistentCellState,
) -> Result<MaterializationReadCandidate, MaterializationReadFailureKind> {
    let repository = dev_instance_request("identity").repository.identity();
    let pool = FleetRuntime::<()>::default().open_admission_for_test();
    let mut connection = connection();
    Arc::make_mut(&mut connection.snapshot).cells =
        vec![colliding, materialization_read_cell("slot-1", "job")];
    pool.connections
        .lock()
        .insert("executor".into(), connection);
    pool.select_materialization_read_candidate("run", "job", "p", &repository, "base")
}

fn expected_fence() -> ResidencyFence {
    ResidencyFence {
        holder: ResidencyHolder::Job {
            job_id: "job".into(),
        },
        incarnation_id: "incarnation-slot-1".into(),
        cell_epoch: 7,
    }
}

#[test]
fn materialization_read_survives_an_idle_cell_sharing_its_id_in_another_project() {
    let candidate = select_with_colliding_cell(same_id_cell_in_other_project(None)).unwrap();
    assert_eq!(candidate.cell_id, "slot-1");
    assert_eq!(candidate.fence, expected_fence());
}

#[test]
fn materialization_read_fences_its_own_holder_not_another_projects() {
    let candidate =
        select_with_colliding_cell(same_id_cell_in_other_project(Some("other-job"))).unwrap();
    assert_eq!(candidate.fence, expected_fence());
}
