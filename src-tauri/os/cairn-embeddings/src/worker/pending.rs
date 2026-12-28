use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::{atomic::AtomicBool, Arc};

use super::{EmbedJob, Lane};

type Sequence = u64;

#[derive(Default)]
pub(super) struct Pending {
    next_sequence: Sequence,
    jobs: HashMap<Sequence, EmbedJob>,
    sessions: HashMap<String, VecDeque<Sequence>>,
    reserved: HashSet<String>,
    in_flight: usize,
    ready: BTreeSet<Sequence>,
    ready_head: Option<Sequence>,
    fences: VecDeque<Sequence>,
    interactive_resources: BTreeSet<Sequence>,
    issues: HashMap<usize, Sequence>,
    #[cfg(test)]
    visible_probes: std::cell::Cell<usize>,
}

pub(super) struct Reservation(HashSet<String>);

pub(super) struct PendingBatch {
    pub(super) jobs: Vec<EmbedJob>,
    pub(super) reservation: Reservation,
}

impl Pending {
    pub(super) fn push(&mut self, job: EmbedJob) {
        let sequence = self.next_sequence;
        self.next_sequence += 1;
        match &job {
            EmbedJob::Event { session_id, .. } => {
                let queue = self.sessions.entry(session_id.clone()).or_default();
                let ready = queue.is_empty() && !self.reserved.contains(session_id);
                queue.push_back(sequence);
                if ready {
                    self.insert_ready(sequence);
                }
            }
            EmbedJob::Resource { .. } => {
                self.interactive_resources.insert(sequence);
                self.insert_ready(sequence);
            }
            EmbedJob::Issue { request } => {
                self.issues
                    .insert(Arc::as_ptr(&request.interactive) as usize, sequence);
                if !job.is_background() {
                    self.interactive_resources.insert(sequence);
                }
                self.insert_ready(sequence);
            }
            EmbedJob::ResetSpace | EmbedJob::ResourceDelete { .. } => {
                self.fences.push_back(sequence);
            }
        }
        self.jobs.insert(sequence, job);
    }

    pub(super) fn promote_issue(&mut self, flag: &Arc<AtomicBool>) {
        if let Some(&sequence) = self.issues.get(&(Arc::as_ptr(flag) as usize)) {
            self.interactive_resources.insert(sequence);
        }
    }

    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.jobs.is_empty() && self.in_flight == 0
    }

    pub(super) fn has_interactive(&self, visible: &HashSet<String>) -> bool {
        self.interactive_head(visible).is_some()
    }

    pub(super) fn has_background(&self) -> bool {
        self.ready_head.is_some_and(|seq| self.before_fence(seq))
    }

    pub(super) fn pop_fence(&mut self) -> Option<EmbedJob> {
        let fence = *self.fences.front()?;
        if self.in_flight != 0 || self.ready_head.is_some_and(|head| head < fence) {
            return None;
        }
        self.fences.pop_front();
        self.jobs.remove(&fence)
    }

    #[cfg(test)]
    pub(super) fn take_batch(
        &mut self,
        lane: Lane,
        visible: &HashSet<String>,
        limit: usize,
    ) -> Option<PendingBatch> {
        self.take_batch_while(lane, visible, limit, |_| true)
    }

    pub(super) fn take_batch_while(
        &mut self,
        lane: Lane,
        visible: &HashSet<String>,
        limit: usize,
        mut accepts: impl FnMut(&EmbedJob) -> bool,
    ) -> Option<PendingBatch> {
        if lane == Lane::Background && self.has_interactive(visible) {
            return None;
        }
        let mut jobs = Vec::new();
        let mut sessions = HashSet::new();
        for _ in 0..limit {
            let sequence = match lane {
                Lane::Interactive => self.interactive_head(visible),
                Lane::Background => self.ready_head.filter(|&seq| self.before_fence(seq)),
            };
            let Some(sequence) = sequence else { break };
            let job = self.jobs.get(&sequence).unwrap();
            if (lane == Lane::Background && !is_background(job, visible)) || !accepts(job) {
                break;
            }
            let job = self.jobs.remove(&sequence).unwrap();
            self.remove_ready(sequence);
            match &job {
                EmbedJob::Event { session_id, .. } => {
                    sessions.insert(session_id.clone());
                    let queue = self.sessions.get_mut(session_id).unwrap();
                    queue.pop_front();
                    if let Some(&next) = queue.front() {
                        self.insert_ready(next);
                    } else {
                        self.sessions.remove(session_id);
                    }
                }
                EmbedJob::Resource { .. } => {
                    self.interactive_resources.remove(&sequence);
                }
                EmbedJob::Issue { request } => {
                    self.issues
                        .remove(&(Arc::as_ptr(&request.interactive) as usize));
                    self.interactive_resources.remove(&sequence);
                }
                EmbedJob::ResetSpace | EmbedJob::ResourceDelete { .. } => unreachable!(),
            }
            jobs.push(job);
        }
        if jobs.is_empty() {
            return None;
        }
        for session in &sessions {
            self.reserved.insert(session.clone());
            if let Some(next) = self.session_head(session) {
                self.remove_ready(next);
            }
        }
        self.in_flight += 1;
        Some(PendingBatch {
            jobs,
            reservation: Reservation(sessions),
        })
    }

    pub(super) fn complete(&mut self, Reservation(sessions): Reservation) {
        self.in_flight -= 1;
        for session in sessions {
            self.reserved.remove(&session);
            if let Some(next) = self.session_head(&session) {
                self.insert_ready(next);
            }
        }
    }

    fn session_head(&self, session: &str) -> Option<Sequence> {
        self.sessions.get(session)?.front().copied()
    }

    fn interactive_head(&self, visible: &HashSet<String>) -> Option<Sequence> {
        self.visible_head(visible).or_else(|| {
            self.interactive_resources
                .first()
                .copied()
                .filter(|&seq| self.before_fence(seq))
        })
    }

    fn visible_head(&self, visible: &HashSet<String>) -> Option<Sequence> {
        visible
            .iter()
            .filter_map(|session| {
                #[cfg(test)]
                self.visible_probes.set(self.visible_probes.get() + 1);
                if self.reserved.contains(session) {
                    return None;
                }
                self.session_head(session)
                    .filter(|&seq| self.before_fence(seq))
            })
            .min()
    }

    fn before_fence(&self, sequence: Sequence) -> bool {
        self.fences.front().is_none_or(|&fence| sequence < fence)
    }

    fn insert_ready(&mut self, sequence: Sequence) {
        self.ready.insert(sequence);
        self.ready_head = Some(self.ready_head.map_or(sequence, |head| head.min(sequence)));
    }

    fn remove_ready(&mut self, sequence: Sequence) {
        self.ready.remove(&sequence);
        if self.ready_head == Some(sequence) {
            self.ready_head = self.ready.first().copied();
        }
    }
}

fn is_background(job: &EmbedJob, visible: &HashSet<String>) -> bool {
    match job {
        EmbedJob::Event { session_id, .. } => !visible.contains(session_id),
        _ => job.is_background(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(session: &str, id: impl ToString) -> EmbedJob {
        EmbedJob::Event {
            session_id: session.into(),
            event_id: id.to_string(),
            text: "event".into(),
            position: None,
        }
    }

    #[test]
    fn visible_selection_probes_session_heads_not_backlog() {
        let mut pending = Pending::default();
        for i in 0..10_000 {
            pending.push(event(&format!("backlog-{i}"), i));
        }
        let visible = HashSet::from(["visible".into(), "empty".into()]);
        let job = event("visible", "new");
        pending.push(job.clone());
        let batch = pending.take_batch(Lane::Interactive, &visible, 1).unwrap();
        assert_eq!(batch.jobs, [job]);
        assert_eq!(pending.visible_probes.get(), visible.len());
        pending.complete(batch.reservation);
        assert_eq!(
            pending
                .take_batch(Lane::Background, &visible, 1)
                .unwrap()
                .jobs,
            [event("backlog-0", 0)]
        );
    }

    #[test]
    fn reservations_preserve_session_fifo_across_promotion_and_ingress() {
        let mut pending = Pending::default();
        let first = event("a", "first");
        let second = event("a", "second");
        let third = event("a", "third");
        let other = event("b", "other");
        pending.push(first.clone());
        let background = pending
            .take_batch(Lane::Background, &HashSet::new(), 1)
            .unwrap();
        assert_eq!(background.jobs, [first]);
        pending.push(second.clone());
        pending.push(other.clone());
        pending.push(third.clone());
        let visible = HashSet::from(["a".into(), "b".into()]);
        let interactive = pending.take_batch(Lane::Interactive, &visible, 8).unwrap();
        assert_eq!(interactive.jobs, [other]);
        pending.complete(interactive.reservation);
        assert!(!pending.has_interactive(&visible));
        assert!(!pending.has_background());
        pending.complete(background.reservation);
        let next = pending.take_batch(Lane::Interactive, &visible, 8).unwrap();
        assert_eq!(next.jobs, [second, third]);
        assert!(!pending.is_empty());
        pending.complete(next.reservation);
        assert!(pending.is_empty());
    }

    #[test]
    fn provider_prefix_leaves_rejected_tail_at_original_sequence() {
        let mut pending = Pending::default();
        let first = event("a", "first");
        let second = event("a", "second");
        let third = event("b", "third");
        for job in [first.clone(), second.clone(), third.clone()] {
            pending.push(job);
        }
        let visible = HashSet::new();
        let batch = pending
            .take_batch_while(Lane::Background, &visible, 8, |job| job == &first)
            .unwrap();
        assert_eq!(batch.jobs, [first]);
        pending.complete(batch.reservation);
        assert_eq!(
            pending
                .take_batch(Lane::Background, &visible, 8)
                .unwrap()
                .jobs,
            [second, third]
        );
    }

    #[test]
    fn multiple_fences_wait_for_queued_and_started_predecessors() {
        let mut pending = Pending::default();
        let early = event("a", "early");
        let resource = EmbedJob::resource("file:test", "before".into());
        let delete = EmbedJob::resource("file:test", String::new());
        let late = event("b", "late");
        for job in [
            early.clone(),
            resource.clone(),
            delete.clone(),
            late.clone(),
            EmbedJob::ResetSpace,
        ] {
            pending.push(job);
        }
        let visible = HashSet::from(["b".into()]);
        assert!(pending.pop_fence().is_none());
        let interactive = pending.take_batch(Lane::Interactive, &visible, 8).unwrap();
        assert_eq!(interactive.jobs, [resource]);
        let background = pending.take_batch(Lane::Background, &visible, 8).unwrap();
        assert_eq!(background.jobs, [early]);
        assert!(!pending.has_background());
        assert!(!pending.has_interactive(&visible));
        pending.complete(background.reservation);
        assert!(pending.pop_fence().is_none());
        pending.complete(interactive.reservation);
        assert_eq!(pending.pop_fence(), Some(delete));
        let after_delete = pending.take_batch(Lane::Interactive, &visible, 8).unwrap();
        assert_eq!(after_delete.jobs, [late]);
        assert!(pending.pop_fence().is_none());
        pending.complete(after_delete.reservation);
        assert_eq!(pending.pop_fence(), Some(EmbedJob::ResetSpace));
        assert!(pending.is_empty());
    }
}
