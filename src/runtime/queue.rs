//! @locus component: setpoint.runtime

use std::collections::{BTreeSet, HashMap, HashSet};

use tokio::time::Instant;

use crate::ResourceId;

/// One deadline per key; the earliest request wins. Active keys remain pending.
#[derive(Default)]
pub(super) struct Queue {
    deadlines: BTreeSet<(Instant, ResourceId)>,
    keys: HashMap<ResourceId, Instant>,
}

impl Queue {
    pub fn schedule(&mut self, uid: ResourceId, due: Instant) {
        if let Some(previous) = self.keys.get(&uid) {
            if *previous <= due {
                return;
            }
            self.deadlines.remove(&(*previous, uid));
        }
        self.keys.insert(uid, due);
        self.deadlines.insert((due, uid));
    }

    pub fn remove(&mut self, uid: ResourceId) {
        if let Some(due) = self.keys.remove(&uid) {
            self.deadlines.remove(&(due, uid));
        }
    }

    pub fn next(&self, active: &HashSet<ResourceId>) -> Option<Instant> {
        self.deadlines
            .iter()
            .find(|(_, uid)| !active.contains(uid))
            .map(|(due, _)| *due)
    }

    pub fn pop_ready(&mut self, active: &HashSet<ResourceId>) -> Option<ResourceId> {
        let now = Instant::now();
        let item = self
            .deadlines
            .iter()
            .take_while(|(due, _)| *due <= now)
            .find(|(_, uid)| !active.contains(uid))
            .copied();
        item.map(|(_, uid)| {
            self.remove(uid);
            uid
        })
    }

    pub fn len(&self) -> usize {
        self.keys.len()
    }

    pub fn contains(&self, uid: ResourceId) -> bool {
        self.keys.contains_key(&uid)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn earliest_deadline_wins_and_active_keys_do_not_block_others() {
        let mut queue = Queue::default();
        let a = ResourceId::new_v4();
        let b = ResourceId::new_v4();
        let now = Instant::now();
        queue.schedule(a, now + std::time::Duration::from_secs(2));
        queue.schedule(a, now);
        queue.schedule(a, now + std::time::Duration::from_secs(4));
        queue.schedule(b, now);
        assert_eq!(queue.len(), 2);
        let active = HashSet::from([a]);
        assert_eq!(queue.pop_ready(&active), Some(b));
        assert_eq!(queue.next(&active), None);
        assert_eq!(queue.pop_ready(&HashSet::new()), Some(a));
        assert_eq!(queue.len(), 0);
    }
}
