use std::collections::{HashMap, VecDeque};

/// Type of work the scheduler handles.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkKind {
    MarginRecalc,
    PricingRecalc,
}

/// Logical work item tagged with a priority.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkItem {
    pub account_id: u64,
    pub priority: u8,
    pub kind: WorkKind,
}

/// Classify an account into a priority bucket based on riskiness.
pub fn classify_priority(equity: f64, margin: f64, exposure_notional: f64) -> u8 {
    if margin <= 0.0 || exposure_notional <= 0.0 {
        return 2;
    }
    let coverage = equity / margin;
    let leverage = exposure_notional / equity.max(1e-8);
    if coverage < 1.0 || leverage > 8.0 {
        0
    } else if coverage < 1.2 || leverage > 4.0 {
        1
    } else {
        2
    }
}

/// Simple two-tier scheduler that always prefers tier1.
pub struct PriorityScheduler {
    tier1: VecDeque<WorkItem>,
    tier2: VecDeque<WorkItem>,
}

impl PriorityScheduler {
    pub fn new() -> Self {
        Self {
            tier1: VecDeque::new(),
            tier2: VecDeque::new(),
        }
    }

    pub fn enqueue(&mut self, item: WorkItem) {
        if item.priority == 0 {
            self.tier1.push_back(item);
        } else {
            self.tier2.push_back(item);
        }
    }

    pub fn dequeue_next(&mut self) -> Option<WorkItem> {
        if let Some(item) = self.tier1.pop_front() {
            return Some(item);
        }
        self.tier2.pop_front()
    }
}

/// Cache key for coarse-grained pricing/risk buckets.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct BucketKey {
    pub instrument_id: u64,
    pub s_bin: i32,
    pub sigma_bin: i32,
}

pub fn key_from(spot: f64, sigma: f64, s_tick: f64, sigma_tick: f64, instrument_id: u64) -> BucketKey {
    let s_tick = s_tick.abs().max(1e-9);
    let sigma_tick = sigma_tick.abs().max(1e-9);
    let s_bin = (spot / s_tick).floor() as i32;
    let sigma_bin = (sigma / sigma_tick).floor() as i32;
    BucketKey {
        instrument_id,
        s_bin,
        sigma_bin,
    }
}

/// Simple bounded cache for coarse pricing/vol buckets.
pub struct BucketCache<V> {
    bins: HashMap<BucketKey, V>,
    max_size: usize,
}

impl<V> BucketCache<V> {
    pub fn new(max_size: usize) -> Self {
        Self {
            bins: HashMap::new(),
            max_size: max_size.max(1),
        }
    }

    pub fn get(&self, key: &BucketKey) -> Option<&V> {
        self.bins.get(key)
    }

    pub fn get_or_insert_with<F: FnOnce() -> V>(&mut self, key: BucketKey, f: F) -> &V {
        if self.bins.len() >= self.max_size && !self.bins.contains_key(&key) {
            if let Some(first_key) = self.bins.keys().next().cloned() {
                self.bins.remove(&first_key);
            }
        }
        self.bins.entry(key).or_insert_with(f)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn priority_queue_prefers_tier1() {
        let mut scheduler = PriorityScheduler::new();
        scheduler.enqueue(WorkItem {
            account_id: 2,
            priority: 2,
            kind: WorkKind::MarginRecalc,
        });
        scheduler.enqueue(WorkItem {
            account_id: 1,
            priority: 0,
            kind: WorkKind::PricingRecalc,
        });
        let first = scheduler.dequeue_next().unwrap();
        assert_eq!(first.account_id, 1);
        let second = scheduler.dequeue_next().unwrap();
        assert_eq!(second.account_id, 2);
    }

    #[test]
    fn bucket_cache_reuses_entries() {
        let mut cache = BucketCache::new(2);
        let key = key_from(101.0, 0.5, 10.0, 0.1, 1);
        let counter = AtomicUsize::new(0);
        {
            let _ = cache.get_or_insert_with(key.clone(), || {
                counter.fetch_add(1, Ordering::SeqCst);
                42
            });
        }
        {
            let v = cache.get_or_insert_with(key.clone(), || {
                counter.fetch_add(1, Ordering::SeqCst);
                43
            });
            assert_eq!(*v, 42);
        }
        assert_eq!(counter.load(Ordering::SeqCst), 1);
    }
}
