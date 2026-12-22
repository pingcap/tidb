//! A worker's timer queue: Go's per-P timer heap (`runtime.timers`), here a
//! binary min-heap over a slab of timers that know their heap position, so
//! a timer stopped before it fires (every RPC whose answer comes first) is
//! removed in place. Slots and heap reuse their storage: adding or stopping
//! a timer allocates nothing once the queue has grown to its working size.

use std::task::Waker;

/// A registered timer: its slot and the registration's sequence number,
/// which tells a live timer from a slot reused since.
pub(super) type TimerKey = (u32, u64);

const FREE: u32 = u32::MAX;

struct Slot {
    deadline: u64,
    seq: u64,
    /// The slot's index in `heap`, or `FREE`.
    pos: u32,
    waker: Option<Waker>,
}

#[derive(Default)]
pub(super) struct TimerHeap {
    /// Slot indices, a min-heap by (deadline, seq).
    heap: Vec<u32>,
    slots: Vec<Slot>,
    free: Vec<u32>,
}

impl TimerHeap {
    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.heap.len()
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.heap.is_empty()
    }

    /// The earliest deadline.
    pub(super) fn first_deadline(&self) -> Option<u64> {
        self.heap.first().map(|&slot| self.slots[slot as usize].deadline)
    }

    /// Adds a timer that wakes `waker` at `deadline`; `seq` is unique per
    /// registration.
    pub(super) fn insert(&mut self, deadline: u64, seq: u64, waker: Waker) -> TimerKey {
        let slot = Slot { deadline, seq, pos: u32::try_from(self.heap.len()).expect("timer count fits u32"), waker: Some(waker) };
        let index = match self.free.pop() {
            Some(index) => {
                self.slots[index as usize] = slot;
                index
            }
            None => {
                self.slots.push(slot);
                u32::try_from(self.slots.len() - 1).expect("timer count fits u32")
            }
        };
        self.heap.push(index);
        self.sift_up(self.heap.len() - 1);
        (index, seq)
    }

    /// The waker of the live timer `key`.
    pub(super) fn get_mut(&mut self, key: TimerKey) -> Option<&mut Waker> {
        let slot = self.slots.get_mut(key.0 as usize)?;
        if slot.seq != key.1 || slot.pos == FREE {
            return None;
        }
        slot.waker.as_mut()
    }

    /// Stops the live timer `key`, returning its waker.
    pub(super) fn remove(&mut self, key: TimerKey) -> Option<Waker> {
        let slot = self.slots.get(key.0 as usize)?;
        if slot.seq != key.1 || slot.pos == FREE {
            return None;
        }
        Some(self.remove_at(slot.pos as usize))
    }

    /// Removes and returns the earliest timer's waker if it is due at `now`.
    pub(super) fn pop_due(&mut self, now: u64) -> Option<Waker> {
        let &first = self.heap.first()?;
        if self.slots[first as usize].deadline > now {
            return None;
        }
        Some(self.remove_at(0))
    }

    fn remove_at(&mut self, pos: usize) -> Waker {
        let index = self.heap[pos];
        let last = self.heap.pop().expect("a live timer is in the heap");
        if pos < self.heap.len() {
            self.heap[pos] = last;
            self.slots[last as usize].pos = u32::try_from(pos).expect("timer count fits u32");
            // The moved timer goes up or down, whichever its order needs.
            let at = self.sift_up(pos);
            self.sift_down(at);
        }
        let slot = &mut self.slots[index as usize];
        slot.pos = FREE;
        self.free.push(index);
        slot.waker.take().expect("a live timer has its waker")
    }

    fn less(&self, a: u32, b: u32) -> bool {
        let (a, b) = (&self.slots[a as usize], &self.slots[b as usize]);
        (a.deadline, a.seq) < (b.deadline, b.seq)
    }

    fn place(&mut self, pos: usize, index: u32) {
        self.heap[pos] = index;
        self.slots[index as usize].pos = u32::try_from(pos).expect("timer count fits u32");
    }

    /// Moves the timer at `pos` up to its place; returns where it lands.
    fn sift_up(&mut self, mut pos: usize) -> usize {
        let index = self.heap[pos];
        while pos > 0 {
            let parent = (pos - 1) / 2;
            if !self.less(index, self.heap[parent]) {
                break;
            }
            self.place(pos, self.heap[parent]);
            pos = parent;
        }
        self.place(pos, index);
        pos
    }

    fn sift_down(&mut self, mut pos: usize) {
        let index = self.heap[pos];
        let len = self.heap.len();
        loop {
            let left = 2 * pos + 1;
            if left >= len {
                break;
            }
            let right = left + 1;
            let child = if right < len && self.less(self.heap[right], self.heap[left]) { right } else { left };
            if !self.less(self.heap[child], index) {
                break;
            }
            self.place(pos, self.heap[child]);
            pos = child;
        }
        self.place(pos, index);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::task::Wake;

    /// A waker that records its timer's sequence when woken, so a fired
    /// waker shows which timer it was.
    struct Named(u64, Arc<std::sync::Mutex<Vec<u64>>>);

    impl Wake for Named {
        fn wake(self: Arc<Self>) {
            self.1.lock().unwrap().push(self.0);
        }
    }

    fn named(seq: u64) -> Waker {
        Waker::from(Arc::new(Named(seq, Arc::default())))
    }

    fn logged(seq: u64, log: &Arc<std::sync::Mutex<Vec<u64>>>) -> Waker {
        Waker::from(Arc::new(Named(seq, Arc::clone(log))))
    }

    /// The heap fires timers in (deadline, seq) order and stops exactly the
    /// live ones, as the ordered map it replaces did; checked against that
    /// map over a random mix of adds, stops (live and stale) and fires.
    #[test]
    fn timers_fire_and_stop_as_an_ordered_map_does() {
        let mut heap = TimerHeap::default();
        let log = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut model: BTreeMap<(u64, u64), ()> = BTreeMap::new();
        let mut keys: Vec<(TimerKey, (u64, u64))> = Vec::new();
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let mut now = 0u64;
        for seq in 0..20_000u64 {
            match next() % 4 {
                0 | 1 => {
                    let deadline = now + next() % 64;
                    let key = heap.insert(deadline, seq, logged(seq, &log));
                    model.insert((deadline, seq), ());
                    keys.push((key, (deadline, seq)));
                }
                2 if !keys.is_empty() => {
                    // Stale keys (fired or stopped before) are stopped too.
                    let (key, model_key) = keys.swap_remove((next() % keys.len() as u64) as usize);
                    assert_eq!(heap.remove(key).is_some(), model.remove(&model_key).is_some());
                }
                _ => {
                    now += next() % 8;
                    loop {
                        let expected = model.first_key_value().filter(|(key, _)| key.0 <= now).map(|(key, _)| *key);
                        let fired = heap.pop_due(now);
                        assert_eq!(fired.is_some(), expected.is_some());
                        let Some(expected) = expected else { break };
                        model.remove(&expected);
                        fired.unwrap().wake();
                        assert_eq!(log.lock().unwrap().last(), Some(&expected.1), "the earliest timer fires first");
                    }
                }
            }
            assert_eq!(heap.len(), model.len());
            assert_eq!(heap.first_deadline(), model.first_key_value().map(|(key, _)| key.0));
        }
    }

    /// The fired order is (deadline, seq), and a stopped timer never fires.
    #[test]
    fn a_stopped_timer_never_fires_and_order_is_deadline_then_sequence() {
        let mut heap = TimerHeap::default();
        let a = heap.insert(5, 1, named(1));
        let _b = heap.insert(5, 2, named(2));
        let _c = heap.insert(3, 3, named(3));
        let d = heap.insert(1, 4, named(4));
        assert!(heap.remove(d).is_some());
        assert!(heap.remove(d).is_none(), "a stopped timer stops once");
        assert!(heap.remove(a).is_some());
        let mut fired = Vec::new();
        while let Some(deadline) = heap.first_deadline() {
            heap.pop_due(deadline).unwrap();
            fired.push(deadline);
        }
        assert_eq!(fired, [3, 5]);
        // A slot reused after its timer fired is a new timer: the old key
        // does not reach it.
        let e = heap.insert(9, 5, named(5));
        assert!(heap.get_mut(a).is_none());
        assert!(heap.get_mut(e).is_some());
    }
}
