//! Local bounded admission and round-robin scheduling across active owners.
//! Durable commands stay in their journal. Queued values are only work hints.
use std::collections::{HashMap, VecDeque};
use std::hash::Hash;
use std::num::NonZeroUsize;

/// Both limits cover waiting jobs, excluding work already in progress.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct QueueLimits {
    /// Maximum number of jobs across all owners.
    pub total: NonZeroUsize,
    /// Maximum waiting jobs for one owner, subject to the total limit.
    pub per_owner: NonZeroUsize,
}

/// The caller retains the job on rejection and decides whether to retry.
#[derive(Debug, Eq, PartialEq)]
pub enum Refused<J> {
    /// There is no space left in this queue.
    Full(J),
    /// The owner's waiting quota is exhausted.
    OwnerLimit(J),
}

/// One FIFO per active owner, one turn per owner per round.
/// Scheduling is by job count. Time limits belong to the executor.
pub struct FairQueue<K, J> {
    limits: QueueLimits,
    owners: VecDeque<K>,
    jobs: HashMap<K, VecDeque<J>>,
    waiting: usize,
}
impl<K: Eq + Hash + Clone, J> FairQueue<K, J> {
    /// Start empty without reserving the maximum amount of memory.
    pub fn new(limits: QueueLimits) -> Self {
        Self {
            limits,
            owners: VecDeque::new(),
            jobs: HashMap::new(),
            waiting: 0,
        }
    }
    /// Admit a hint once. No retries, sleeps or implicit eviction.
    pub fn push(&mut self, owner: K, job: J) -> Result<(), Refused<J>> {
        if self.waiting >= self.limits.total.get() {
            return Err(Refused::Full(job));
        }
        let fifo = self.jobs.entry(owner.clone()).or_default();
        if fifo.len() >= self.limits.per_owner.get() {
            return Err(Refused::OwnerLimit(job));
        }
        if fifo.is_empty() {
            self.owners.push_back(owner)
        }
        fifo.push_back(job);
        self.waiting += 1;
        Ok(())
    }
    /// Return the next owner and its oldest job. This does not grant permission to send.
    pub fn pop(&mut self) -> Option<(K, J)> {
        let owner = self.owners.pop_front()?;
        let fifo = self.jobs.get_mut(&owner).expect("active owner");
        let job = fifo.pop_front().expect("active queue");
        if fifo.is_empty() {
            self.jobs.remove(&owner);
        } else {
            self.owners.push_back(owner.clone())
        }
        self.waiting -= 1;
        Some((owner, job))
    }
    /// Count all waiting jobs.
    pub fn len(&self) -> usize {
        self.waiting
    }
    /// Whether there are no waiting jobs.
    pub fn is_empty(&self) -> bool {
        self.waiting == 0
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bounded_fifo_and_rotation() {
        let mut queue = FairQueue::new(QueueLimits {
            total: 4.try_into().unwrap(),
            per_owner: 2.try_into().unwrap(),
        });
        queue.push("hot", 1).unwrap();
        queue.push("hot", 2).unwrap();
        assert_eq!(queue.push("hot", 3), Err(Refused::OwnerLimit(3)));
        queue.push("quiet", 4).unwrap();
        queue.push("other", 5).unwrap();
        assert_eq!(queue.push("fourth", 6), Err(Refused::Full(6)));
        assert_eq!(queue.pop(), Some(("hot", 1)));
        queue.push("hot", 3).unwrap();
        assert_eq!(queue.pop(), Some(("quiet", 4)));
        assert_eq!(queue.pop(), Some(("other", 5)));
        assert_eq!(queue.pop(), Some(("hot", 2)));
        assert_eq!(queue.pop(), Some(("hot", 3)));
        assert!(queue.is_empty());
        assert!(queue.jobs.is_empty());
        assert_eq!(queue.pop(), None);
    }
    #[test]
    fn continuously_backlogged_owners_receive_equal_turns() {
        let mut queue = FairQueue::new(QueueLimits {
            total: 10.try_into().unwrap(),
            per_owner: 8.try_into().unwrap(),
        });
        for job in 0..8 {
            queue.push(0, job).unwrap();
        }
        for owner in 1..3 {
            queue.push(owner, 0).unwrap();
        }
        for turn in 0..10_000 {
            for expected in 0..3 {
                let (owner, job) = queue.pop().unwrap();
                assert_eq!((owner, job), (expected, turn));
                queue
                    .push(owner, turn + if owner == 0 { 8 } else { 1 })
                    .unwrap();
            }
        }
        assert_eq!(queue.len(), 10);
    }
}
