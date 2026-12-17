use crate::identity::KernelProcess;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CensusRow {
    pub process: KernelProcess,
    pub resident_bytes: Option<u64>,
    pub physical_footprint_bytes: Option<u64>,
    pub cpu_ms: Option<u64>,
    pub uninterruptible: bool,
    pub storage_io_bytes: Option<u64>,
    pub write_evidence: Option<WriteEvidence>,
    pub scheduling: Option<SchedulingTimes>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SchedulingTimes {
    pub runnable_ms: u64,
    pub cpu_ms: u64,
    pub performance_cpu_ms: Option<u64>,
}

#[derive(Clone, Copy, Debug)]
pub struct CpuTimes {
    pub process: KernelProcess,
    pub user_ms: u64,
    pub system_ms: u64,
}

#[derive(Default)]
pub struct Census {
    pub rows: Vec<CensusRow>,
    pub cpu_times: Vec<CpuTimes>,
    pub unreadable: Vec<u32>,
    pub storage_wanted: Vec<u32>,
    pub footprint_wanted: Vec<u32>,
    pub unverified_parents: Vec<(u32, u32)>,
    pub enumeration_incomplete: bool,
}

impl Census {
    pub fn clear(&mut self) {
        self.rows.clear();
        self.cpu_times.clear();
        self.unreadable.clear();
        self.storage_wanted.clear();
        self.footprint_wanted.clear();
        self.unverified_parents.clear();
        self.enumeration_incomplete = false;
    }

    pub fn wants_storage(&self, pid: u32) -> bool {
        self.storage_wanted.binary_search(&pid).is_ok()
    }

    pub fn wants_footprint(&self, pid: u32) -> bool {
        self.footprint_wanted.binary_search(&pid).is_ok()
    }

    pub fn row(&self, pid: u32) -> Option<&CensusRow> {
        self.rows
            .binary_search_by_key(&pid, |row| row.process.pid)
            .ok()
            .map(|index| &self.rows[index])
    }
}

pub type CensusFn = Arc<dyn Fn(&mut Census) -> bool + Send + Sync>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WriteEvidence {
    Linux {
        write_bytes: u64,
        cancelled_write_bytes: u64,
    },
    Darwin {
        disk_bytes_written: u64,
    },
    WindowsApproximate {
        logical_write_transfer_bytes: u64,
    },
}
