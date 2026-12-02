use std::cell::UnsafeCell;
use std::collections::HashMap;
use std::hash::BuildHasher;
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};

use super::{DrainMetricCollectorTrait, MetricCollectorTrait, MetricDrain};
use crate::dogstats::aggregator::{
    to_agg_entry_key, AggregatorEntryKey, HistogramWrapper, LookupKey, LookupKeySorted, RemoveKey,
};
use crate::dogstats::collector::{MetricFrameRef, MetricKind, MetricSuffix, MetricValue};
use crate::dogstats::histogram_config::{
    resolve_histogram_configs, HistogramBaseMetric, HistogramConfig, ResolvedHistogramConfig,
    ResolvedHistogramConfigs,
};
use crate::dogstats::sorted_tags::{
    combine_metric_tags_hash, hash_tags, next_collector_id, PreparedMetric,
};
use crate::dogstats::{Aggregator, RylvStr, RylvTag, RylvTags, SortedTags};
use crate::error::histogram_record_error;
use crate::{DefaultMetricHasher, MetricResult};
use arc_swap::ArcSwap;
use dashmap::{DashMap, SharedValue};
use hdrhistogram::RecordError;

/// State for an averaged gauge: an exact wide sum plus a sample count.
///
/// The sum is an `i128` guarded by a CAS spinlock rather than a plain
/// `fetch_add` on a narrower integer: this keeps the emitted mean exact for
/// any realistic number of samples (the mean of two `i64::MAX` samples must
/// stay exact) at the cost of a contended same-key spin — waiters spin on
/// `sum_lock` instead of each issuing a single `fetch_add`. Measured on the
/// contended same-key path this costs roughly +50% for `gauge_avg` and +20%
/// for `count_add` (whose saturating add is a CAS-retry loop for the same
/// reason); uncontended it is ~6-9%. The contended case is covered by the
/// `gauge_avg`/`count_add` same-key benches in
/// `benches/shared_collector_contention.rs`.
pub struct GaugeState {
    /// Accumulated sum of the sampled values. Wider than the sampled `i64`
    /// values so that accumulating any realistic number of samples cannot
    /// overflow (the mean of two `i64::MAX` samples must stay exact).
    ///
    /// Guarded by `sum_lock`; the hot path stays allocation-free.
    sum: UnsafeCell<i128>,
    sum_lock: AtomicU8,
    pub count: AtomicU64,
}

// SAFETY: `sum` is only accessed while holding `sum_lock`, whose acquire and
// release orderings make every access mutually exclusive.
unsafe impl Sync for GaugeState {}

impl GaugeState {
    const fn empty() -> Self {
        Self {
            sum: UnsafeCell::new(0),
            sum_lock: AtomicU8::new(0),
            count: AtomicU64::new(0),
        }
    }

    #[inline]
    fn lock(&self) {
        while self
            .sum_lock
            .compare_exchange_weak(0, 1, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            std::hint::spin_loop();
        }
    }

    #[inline]
    fn unlock(&self) {
        self.sum_lock.store(0, Ordering::Release);
    }

    /// Accumulates one sampled value into the sum.
    #[inline]
    pub(crate) fn record(&self, value: i64) {
        self.lock();
        // SAFETY: `sum` is only accessed while holding `sum_lock`.
        unsafe {
            *self.sum.get() += i128::from(value);
        }
        self.unlock();
    }

    /// Returns the accumulated sum and resets it to zero.
    #[inline]
    pub(crate) fn take_sum(&self) -> i128 {
        self.lock();
        // SAFETY: `sum` is only accessed while holding `sum_lock`.
        let sum = unsafe { *self.sum.get() };
        unsafe {
            *self.sum.get() = 0;
        }
        self.unlock();
        sum
    }
}

pub struct GaugeLastState {
    value: AtomicI64,
    state: AtomicU8,
}

impl GaugeLastState {
    const LOCKED: u8 = 1;
    const PRESENT: u8 = 2;

    const fn empty() -> Self {
        Self {
            value: AtomicI64::new(0),
            state: AtomicU8::new(0),
        }
    }

    #[inline]
    fn lock(&self) -> u8 {
        let mut state = self.state.load(Ordering::Relaxed);
        loop {
            if state & Self::LOCKED != 0 {
                std::hint::spin_loop();
                state = self.state.load(Ordering::Relaxed);
                continue;
            }

            match self.state.compare_exchange_weak(
                state,
                state | Self::LOCKED,
                Ordering::Acquire,
                Ordering::Relaxed,
            ) {
                Ok(previous) => return previous,
                Err(actual) => state = actual,
            }
        }
    }

    #[inline]
    fn store(&self, value: i64) {
        self.lock();
        self.value.store(value, Ordering::Relaxed);
        self.state.store(Self::PRESENT, Ordering::Release);
    }

    #[inline]
    fn take(&self) -> Option<i64> {
        let previous = self.lock();
        let value = (previous & Self::PRESENT != 0).then(|| self.value.load(Ordering::Relaxed));
        self.state.store(0, Ordering::Release);
        value
    }
}

/// Configuration options for the metric collector.
///
/// This variant does not spawn a background job and does not perform network I/O.
/// Collected metrics can be drained by calling [`SharedCollector::try_begin_drain`].
#[derive(Debug)]
pub struct SharedCollectorOptions<S = DefaultMetricHasher>
where
    S: BuildHasher + Clone,
{
    /// Prefix prepended verbatim to all metric names.
    pub stats_prefix: String,
    /// Per-metric histogram configuration for custom precision settings.
    pub histogram_configs: std::collections::HashMap<String, HistogramConfig, S>,
    /// Default histogram configuration when metric-specific config is absent.
    pub default_histogram_config: HistogramConfig,
    /// Hasher builder used by internal aggregation maps.
    pub hasher_builder: S,
}

impl Default for SharedCollectorOptions<DefaultMetricHasher> {
    #[cold]
    fn default() -> Self {
        Self {
            stats_prefix: String::new(),
            histogram_configs: std::collections::HashMap::new(),
            default_histogram_config: HistogramConfig::default(),
            hasher_builder: DefaultMetricHasher::new(),
        }
    }
}
/// A shared metrics collector.
///
/// Unlike [`crate::MetricCollector`], this type does not spawn a background thread and does not
/// perform any network I/O. Metrics are aggregated in-memory and can be emitted by calling
/// [`crate::DrainMetricCollectorTrait::try_begin_drain`].
pub struct SharedCollector<S = DefaultMetricHasher>
where
    S: BuildHasher + Clone,
{
    current_aggregator: Arc<ArcSwap<Aggregator<S>>>,
    pending_to_process_aggregator: Mutex<Option<Arc<Aggregator<S>>>>,
    available_aggregator: Mutex<Option<Aggregator<S>>>,
    hasher_builder: S,
    collector_id: u64,
    pool_count: usize,
    default_histogram_config: ResolvedHistogramConfig,
    histogram_configs: std::collections::HashMap<String, ResolvedHistogramConfig, S>,
    stats_prefix: String,
}

impl Default for SharedCollector {
    #[cold]
    fn default() -> Self {
        Self::new(SharedCollectorOptions::default())
    }
}

/// Owns a drained aggregator generation, recycling it after all frame borrows end.
pub struct SharedDrain<'a, S>
where
    S: BuildHasher + Clone,
{
    collector: &'a SharedCollector<S>,
    aggregator: Option<Aggregator<S>>,
    removals: Vec<(DrainStage, RemoveKey)>,
}

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum DrainStage {
    Count,
    Gauge,
    GaugeLast,
    Histogram,
    Timing,
    Done,
}

type CountDrainIter<'a, S> = dashmap::iter::Iter<
    'a,
    AggregatorEntryKey<S>,
    AtomicI64,
    S,
    DashMap<AggregatorEntryKey<S>, AtomicI64, S>,
>;
type GaugeDrainIter<'a, S> = dashmap::iter::Iter<
    'a,
    AggregatorEntryKey<S>,
    GaugeState,
    S,
    DashMap<AggregatorEntryKey<S>, GaugeState, S>,
>;
type GaugeLastDrainIter<'a, S> = dashmap::iter::Iter<
    'a,
    AggregatorEntryKey<S>,
    GaugeLastState,
    S,
    DashMap<AggregatorEntryKey<S>, GaugeLastState, S>,
>;
type HistogramDrainIter<'a, S> = dashmap::iter::IterMut<
    'a,
    AggregatorEntryKey<S>,
    HistogramWrapper,
    S,
    DashMap<AggregatorEntryKey<S>, HistogramWrapper, S>,
>;
type TimingDrainIter<'a, S> = dashmap::iter::IterMut<
    'a,
    AggregatorEntryKey<S>,
    HistogramWrapper,
    S,
    DashMap<AggregatorEntryKey<S>, HistogramWrapper, S>,
>;

/// Stateful borrowed frame drainer.
pub struct Frames<'a, S>
where
    S: BuildHasher + Clone,
{
    prefix: &'a str,
    stage: DrainStage,
    count_iter: Option<CountDrainIter<'a, S>>,
    gauge_iter: Option<GaugeDrainIter<'a, S>>,
    gauge_last_iter: Option<GaugeLastDrainIter<'a, S>>,
    histogram_iter: Option<HistogramDrainIter<'a, S>>,
    timing_iter: Option<TimingDrainIter<'a, S>>,
    keys_to_remove: &'a mut Vec<(DrainStage, RemoveKey)>,
    pending_histogram: Option<PendingHistogram<'a, S>>,
    pending_timing: Option<PendingHistogram<'a, S>>,
}

struct PendingHistogram<'a, S>
where
    S: BuildHasher + Clone,
{
    metric: &'a str,
    tags: &'a str,
    entry: dashmap::mapref::multiple::RefMutMulti<'a, AggregatorEntryKey<S>, HistogramWrapper>,
    step: usize,
}

impl<S> SharedCollector<S>
where
    S: BuildHasher + Clone,
{
    /// Creates a shared in-memory collector from the provided options.
    #[cold]
    #[must_use]
    pub fn new(options: SharedCollectorOptions<S>) -> Self {
        let hasher_builder = options.hasher_builder.clone();
        let ResolvedHistogramConfigs {
            default_histogram_config,
            histogram_configs,
            pool_specs: _,
            pool_count,
        } = resolve_histogram_configs(
            options.default_histogram_config,
            options.histogram_configs,
            &hasher_builder,
        );
        Self {
            current_aggregator: Arc::new(ArcSwap::new(Arc::new(Aggregator::with_hasher_builder(
                &hasher_builder,
                pool_count,
            )))),
            pending_to_process_aggregator: Mutex::new(None),
            available_aggregator: Mutex::new(None),
            hasher_builder,
            collector_id: next_collector_id(),
            pool_count,
            default_histogram_config,
            histogram_configs,
            stats_prefix: options.stats_prefix,
        }
    }

    #[cold]
    fn begin_drain(&self) -> Option<SharedDrain<'_, S>> {
        let mut pending = self.pending_to_process_aggregator.try_lock().ok()?;
        let alloc_agg = if let Some(alloc_agg) = pending.take() {
            alloc_agg
        } else {
            let aggregator = self
                .available_aggregator
                .try_lock()
                .ok()?
                .take()
                .unwrap_or_else(|| {
                    Aggregator::with_hasher_builder(&self.hasher_builder, self.pool_count)
                });
            self.current_aggregator.swap(Arc::new(aggregator))
        };
        match Arc::try_unwrap(alloc_agg) {
            Ok(aggregator) => Some(SharedDrain {
                collector: self,
                aggregator: Some(aggregator),
                removals: Vec::new(),
            }),
            Err(alloc_agg) => {
                *pending = Some(alloc_agg);
                None
            }
        }
    }
}

impl<S> MetricDrain for SharedDrain<'_, S>
where
    S: BuildHasher + Clone + Send + Sync + 'static,
{
    type Cursor<'a>
        = Frames<'a, S>
    where
        Self: 'a;

    #[allow(clippy::unreachable)]
    fn frames(&mut self) -> Self::Cursor<'_> {
        // The Option is emptied only by Drop, after the final borrow has ended.
        let Some(aggregator) = self.aggregator.as_mut() else {
            unreachable!("drained aggregator is only taken during drop");
        };
        drain_aggregator_frames(aggregator, &self.collector.stats_prefix, &mut self.removals)
    }
}

impl<S> Drop for SharedDrain<'_, S>
where
    S: BuildHasher + Clone,
{
    #[cold]
    fn drop(&mut self) {
        if let Some(aggregator) = self.aggregator.take() {
            cleanup_drained_aggregator(&aggregator, &mut self.removals);
            if let Ok(mut available) = self.collector.available_aggregator.try_lock() {
                *available = Some(aggregator);
            }
        }
    }
}

fn cleanup_drained_aggregator<S: BuildHasher + Clone>(
    aggregator: &Aggregator<S>,
    removals: &mut Vec<(DrainStage, RemoveKey)>,
) {
    for (stage, key) in removals.drain(..) {
        match stage {
            DrainStage::Count => remove_from_map(&aggregator.count, &key, |_| ()),
            DrainStage::Gauge => remove_from_map(&aggregator.gauge, &key, |_| ()),
            DrainStage::GaugeLast => remove_from_map(&aggregator.gauge_last, &key, |_| ()),
            DrainStage::Histogram | DrainStage::Timing => {
                let map = if stage == DrainStage::Histogram {
                    &aggregator.histograms
                } else {
                    &aggregator.timings
                };
                remove_from_map(map, &key, |value| {
                    aggregator.recycle_histogram(value);
                });
            }
            DrainStage::Done => {}
        }
    }
}

fn add_or_insert_entry_read_first<V, S>(
    metric: RylvStr<'_>,
    tags: &[RylvTag<'_>],
    value: i64,
    hashmap: &DashMap<AggregatorEntryKey<S>, V, impl BuildHasher + Clone>,
    record_fn: impl FnOnce(&V, i64) -> MetricResult<()>,
    new_fn: impl FnOnce() -> Option<V>,
) -> MetricResult<()>
where
    S: BuildHasher + Clone,
{
    let lookup_key = build_lookup_key(metric, tags, hashmap);

    #[allow(clippy::cast_possible_truncation)]
    let shard = hashmap.determine_shard(lookup_key.hash as usize);
    let shard_lock = unsafe { hashmap.shards().get_unchecked(shard) };

    // fast path using read lock only
    {
        let read_guard = shard_lock.read();
        let search_result = read_guard.find(lookup_key.hash, |(k, _)| lookup_key.compare(k));
        if let Some(bucket) = search_result {
            // SAFETY: the read guard stays alive through record_fn, so a writer
            // cannot move or free this bucket while it is in use.
            let x = unsafe { bucket.as_ref() }.1.get();
            return record_fn(x, value);
        }
        drop(read_guard);
    }

    let mut guard = shard_lock.write();

    // lookup again
    let search_result = guard.find_or_find_insert_slot(
        lookup_key.hash,
        |(k, _)| lookup_key.compare(k),
        |(k, _)| k.hash,
    );

    match search_result {
        // fast path using write lock
        Ok(bucket) => {
            // SAFETY: because we have a shard_lock with write access, there are no concurrent writer in the shard
            record_fn(unsafe { bucket.as_ref() }.1.get(), value)
        }

        // slow path using write lock, initializing the value
        Err(insert_slot) => {
            if let Some(v) = new_fn() {
                let result = record_fn(&v, value);

                let agg_key = lookup_key.into_key();

                unsafe {
                    guard.insert_in_slot(agg_key.hash, insert_slot, (agg_key, SharedValue::new(v)));
                }
                drop(guard);
                return result;
            }
            Ok(())
        }
    }
}

fn add_or_insert_entry_read_first_sorted<V, S>(
    metric: RylvStr<'_>,
    sorted_tags: &SortedTags<S>,
    value: i64,
    hashmap: &DashMap<AggregatorEntryKey<S>, V, S>,
    record_fn: impl FnOnce(&V, i64) -> MetricResult<()>,
    new_fn: impl FnOnce() -> Option<V>,
) -> MetricResult<()>
where
    S: BuildHasher + Clone,
{
    let hash = combine_metric_tags_hash(hashmap.hasher(), metric.as_ref(), sorted_tags.tags_hash());
    let lookup_key = LookupKeySorted {
        metric,
        sorted_tags,
        hash,
    };

    #[allow(clippy::cast_possible_truncation)]
    let shard = hashmap.determine_shard(lookup_key.hash as usize);
    let shard_lock = unsafe { hashmap.shards().get_unchecked(shard) };

    {
        let read_guard = shard_lock.read();
        let search_result = read_guard.find(lookup_key.hash, |(k, _)| lookup_key.compare(k));
        if let Some(bucket) = search_result {
            let x = unsafe { bucket.as_ref() }.1.get();
            return record_fn(x, value);
        }
        drop(read_guard);
    }

    let mut guard = shard_lock.write();
    let search_result = guard.find_or_find_insert_slot(
        lookup_key.hash,
        |(k, _)| lookup_key.compare(k),
        |(k, _)| k.hash,
    );

    match search_result {
        Ok(bucket) => record_fn(unsafe { bucket.as_ref() }.1.get(), value),
        Err(insert_slot) => {
            if let Some(v) = new_fn() {
                let result = record_fn(&v, value);
                let agg_key = lookup_key.into_key();
                unsafe {
                    guard.insert_in_slot(agg_key.hash, insert_slot, (agg_key, SharedValue::new(v)));
                }
                drop(guard);
                return result;
            }
            Ok(())
        }
    }
}

fn add_or_insert_entry_read_first_prepared<V, S>(
    prepared: &PreparedMetric<S>,
    value: i64,
    hashmap: &DashMap<AggregatorEntryKey<S>, V, S>,
    record_fn: impl FnOnce(&V, i64) -> MetricResult<()>,
    new_fn: impl FnOnce() -> Option<V>,
) -> MetricResult<()>
where
    S: BuildHasher + Clone,
{
    let entry_id = prepared.prepared_id();
    #[allow(clippy::cast_possible_truncation)]
    let shard = hashmap.determine_shard(prepared.hash() as usize);
    let shard_lock = unsafe { hashmap.shards().get_unchecked(shard) };

    {
        let read_guard = shard_lock.read();
        let search_result = read_guard.find(prepared.hash(), |(k, _)| k.id == entry_id);
        if let Some(bucket) = search_result {
            let x = unsafe { bucket.as_ref() }.1.get();
            return record_fn(x, value);
        }

        let search_by_signature = read_guard.find(prepared.hash(), |(k, _)| {
            match_prepared_signature(k, prepared)
        });
        if let Some(bucket) = search_by_signature {
            let (_, val) = unsafe { bucket.as_ref() };
            return record_fn(val.get(), value);
        }
        drop(read_guard);
    }

    let mut guard = shard_lock.write();
    let search_result =
        guard.find_or_find_insert_slot(prepared.hash(), |(k, _)| k.id == entry_id, |(k, _)| k.hash);

    match search_result {
        Ok(bucket) => record_fn(unsafe { bucket.as_ref() }.1.get(), value),
        Err(insert_slot) => {
            if let Some(bucket) = guard.find(prepared.hash(), |(k, _)| {
                match_prepared_signature(k, prepared)
            }) {
                let (_, val) = unsafe { bucket.as_ref() };
                return record_fn(val.get(), value);
            }
            if let Some(v) = new_fn() {
                let result = record_fn(&v, value);
                let agg_key = to_agg_entry_key(prepared);
                unsafe {
                    guard.insert_in_slot(agg_key.hash, insert_slot, (agg_key, SharedValue::new(v)));
                }
                drop(guard);
                return result;
            }
            Ok(())
        }
    }
}

fn build_lookup_key<'a, V, S>(
    metric: RylvStr<'a>,
    tags: &'a [RylvTag<'a>],
    hashmap: &DashMap<AggregatorEntryKey<S>, V, impl BuildHasher + Clone>,
) -> LookupKey<'a>
where
    S: BuildHasher + Clone,
{
    let hasher_builder = hashmap.hasher();
    let tags_hash = hash_tags(hasher_builder, tags);
    let hash = combine_metric_tags_hash(hasher_builder, metric.as_ref(), tags_hash);

    LookupKey {
        metric,
        tags,
        tags_hash,
        hash,
    }
}

fn match_prepared_signature<S: BuildHasher + Clone>(
    key: &AggregatorEntryKey<S>,
    prepared: &PreparedMetric<S>,
) -> bool {
    if key.fingerprint != prepared.fingerprint() {
        return false;
    }
    key.metric.as_ref() == prepared.metric().as_ref() && &key.tags == prepared.tags()
}

fn remove_from_map<V, SH, S>(
    map: &DashMap<AggregatorEntryKey<S>, V, SH>,
    key: &RemoveKey,
    mut on_removed: impl FnMut(V),
) where
    S: BuildHasher + Clone,
    SH: BuildHasher + Clone,
{
    #[allow(clippy::cast_possible_truncation)]
    let shard = map.determine_shard(key.hash as usize);
    let shard_lock = unsafe { map.shards().get_unchecked(shard) };
    let mut guard = shard_lock.write();
    if let Some(bucket) = guard.find(key.hash, |(k, _v)| k.id == key.id) {
        let entry = unsafe { guard.remove(bucket) };
        on_removed(entry.0 .1.into_inner());
    }
}

impl<'a, S> Frames<'a, S>
where
    S: BuildHasher + Clone,
{
    fn emit_count_metric(&mut self) -> Option<MetricFrameRef<'a>> {
        if let Some(iter) = self.count_iter.as_mut() {
            for entry in iter.by_ref() {
                let value = entry.value().load(Ordering::SeqCst);
                if value == 0 {
                    self.keys_to_remove
                        .push((self.stage, entry.key().remove_key()));
                    continue;
                }

                let key = entry.key();
                // SAFETY: the cursor exclusively borrows the aggregator for 'a. Key strings
                // stay in its entries; queued removals run only after all owner borrows end.
                let (metric, tags) = unsafe {
                    (
                        std::mem::transmute::<&str, &'a str>(key.metric.as_ref()),
                        std::mem::transmute::<&str, &'a str>(key.tags.wire_tags()),
                    )
                };
                entry.value().store(0, Ordering::SeqCst);
                return Some(MetricFrameRef {
                    prefix: self.prefix,
                    metric,
                    suffix: MetricSuffix::None,
                    tags,
                    value: MetricValue::Int(value),
                    kind: MetricKind::Count,
                });
            }
        }

        self.count_iter = None;
        self.stage = DrainStage::Gauge;
        None
    }

    fn emit_gauge_metric(&mut self) -> Option<MetricFrameRef<'a>> {
        if let Some(iter) = self.gauge_iter.as_mut() {
            for entry in iter.by_ref() {
                let count = entry.count.load(Ordering::SeqCst);
                if count == 0 {
                    self.keys_to_remove
                        .push((self.stage, entry.key().remove_key()));
                    continue;
                }

                #[allow(clippy::cast_precision_loss)]
                let value = entry.take_sum() as f64 / count as f64;
                let key = entry.key();
                // SAFETY: the cursor exclusively borrows the aggregator for 'a. Key strings
                // stay in its entries; queued removals run only after all owner borrows end.
                let (metric, tags) = unsafe {
                    (
                        std::mem::transmute::<&str, &'a str>(key.metric.as_ref()),
                        std::mem::transmute::<&str, &'a str>(key.tags.wire_tags()),
                    )
                };
                entry.count.store(0, Ordering::SeqCst);
                return Some(MetricFrameRef {
                    prefix: self.prefix,
                    metric,
                    suffix: MetricSuffix::None,
                    tags,
                    value: MetricValue::Float(value),
                    kind: MetricKind::GaugeAvg,
                });
            }
        }

        self.gauge_iter = None;
        self.stage = DrainStage::GaugeLast;
        None
    }

    fn emit_gauge_last_metric(&mut self) -> Option<MetricFrameRef<'a>> {
        if let Some(iter) = self.gauge_last_iter.as_mut() {
            for entry in iter.by_ref() {
                let Some(value) = entry.value().take() else {
                    self.keys_to_remove
                        .push((self.stage, entry.key().remove_key()));
                    continue;
                };

                let key = entry.key();
                let (metric, tags) = unsafe {
                    (
                        std::mem::transmute::<&str, &'a str>(key.metric.as_ref()),
                        std::mem::transmute::<&str, &'a str>(key.tags.wire_tags()),
                    )
                };
                return Some(MetricFrameRef {
                    prefix: self.prefix,
                    metric,
                    suffix: MetricSuffix::None,
                    tags,
                    value: MetricValue::Int(value),
                    kind: MetricKind::Gauge,
                });
            }
        }

        self.gauge_last_iter = None;
        self.stage = DrainStage::Histogram;
        None
    }

    fn load_next_histogram(&mut self) -> bool {
        if let Some(iter) = self.histogram_iter.as_mut() {
            for histogram_entry in iter.by_ref() {
                if histogram_entry.value().histogram.is_empty() {
                    self.keys_to_remove
                        .push((self.stage, histogram_entry.key().remove_key()));
                    continue;
                }

                let key = histogram_entry.key();

                // SAFETY: the cursor exclusively borrows the aggregator for 'a. Key strings
                // stay in its entries; queued removals run only after all owner borrows end.
                let (metric, tags) = unsafe {
                    (
                        std::mem::transmute::<&str, &'a str>(key.metric.as_ref()),
                        std::mem::transmute::<&str, &'a str>(key.tags.wire_tags()),
                    )
                };

                let pending = PendingHistogram {
                    metric,
                    tags,
                    entry: histogram_entry,
                    step: 0,
                };
                self.pending_histogram = Some(pending);
                return true;
            }
        }

        false
    }

    fn emit_pending_histogram(&mut self) -> Option<MetricFrameRef<'a>> {
        let mut pending = self.pending_histogram.take()?;
        loop {
            let entry = pending.entry.value_mut();
            let percentile_count = entry.percentiles.len();
            let frame = match pending.step {
                0 => {
                    pending.step += 1;
                    if entry.emits(HistogramBaseMetric::Count) {
                        Some(MetricFrameRef {
                            prefix: self.prefix,
                            metric: pending.metric,
                            suffix: MetricSuffix::Static(".count"),
                            tags: pending.tags,
                            value: MetricValue::Int(entry.histogram.len().cast_signed()),
                            kind: MetricKind::Count,
                        })
                    } else {
                        None
                    }
                }
                1 => {
                    pending.step += 1;
                    if entry.emits(HistogramBaseMetric::Min) {
                        Some(MetricFrameRef {
                            prefix: self.prefix,
                            metric: pending.metric,
                            suffix: MetricSuffix::Static(".min"),
                            tags: pending.tags,
                            value: MetricValue::Int(entry.min.cast_signed()),
                            kind: MetricKind::Gauge,
                        })
                    } else {
                        None
                    }
                }
                2 => {
                    pending.step += 1;
                    if entry.emits(HistogramBaseMetric::Avg) {
                        Some(MetricFrameRef {
                            prefix: self.prefix,
                            metric: pending.metric,
                            suffix: MetricSuffix::Static(".avg"),
                            tags: pending.tags,
                            value: MetricValue::Float(entry.mean()),
                            kind: MetricKind::Gauge,
                        })
                    } else {
                        None
                    }
                }
                index if index < 3 + percentile_count => {
                    pending.step += 1;
                    let percentile_index = index - 3;
                    let percentile = entry.percentiles[percentile_index];
                    Some(MetricFrameRef {
                        prefix: self.prefix,
                        metric: pending.metric,
                        suffix: MetricSuffix::Percentile(percentile),
                        tags: pending.tags,
                        value: MetricValue::Int(
                            entry
                                .histogram
                                .value_at_quantile(percentile)
                                .clamp(entry.min, entry.max)
                                .cast_signed(),
                        ),
                        kind: MetricKind::Gauge,
                    })
                }
                index if index == 3 + percentile_count => {
                    pending.step += 1;
                    if entry.emits(HistogramBaseMetric::Max) {
                        Some(MetricFrameRef {
                            prefix: self.prefix,
                            metric: pending.metric,
                            suffix: MetricSuffix::Static(".max"),
                            tags: pending.tags,
                            value: MetricValue::Int(entry.max.cast_signed()),
                            kind: MetricKind::Gauge,
                        })
                    } else {
                        None
                    }
                }
                _ => {
                    entry.reset();
                    return None;
                }
            };

            if let Some(frame) = frame {
                self.pending_histogram = Some(pending);
                return Some(frame);
            }
        }
    }

    fn load_next_timing(&mut self) -> bool {
        if let Some(iter) = self.timing_iter.as_mut() {
            for timing_entry in iter.by_ref() {
                if timing_entry.value().histogram.is_empty() {
                    self.keys_to_remove
                        .push((self.stage, timing_entry.key().remove_key()));
                    continue;
                }

                let key = timing_entry.key();

                // SAFETY: the cursor exclusively borrows the aggregator for 'a. Key strings
                // stay in its entries; queued removals run only after all owner borrows end.
                let (metric, tags) = unsafe {
                    (
                        std::mem::transmute::<&str, &'a str>(key.metric.as_ref()),
                        std::mem::transmute::<&str, &'a str>(key.tags.wire_tags()),
                    )
                };

                let pending = PendingHistogram {
                    metric,
                    tags,
                    entry: timing_entry,
                    step: 0,
                };
                self.pending_timing = Some(pending);
                return true;
            }
        }

        false
    }

    fn emit_pending_timing(&mut self) -> Option<MetricFrameRef<'a>> {
        let mut pending = self.pending_timing.take()?;
        loop {
            let entry = pending.entry.value_mut();
            let percentile_count = entry.percentiles.len();
            let frame = match pending.step {
                0 => {
                    pending.step += 1;
                    if entry.emits(HistogramBaseMetric::Count) {
                        Some(MetricFrameRef {
                            prefix: self.prefix,
                            metric: pending.metric,
                            suffix: MetricSuffix::Static(".count"),
                            tags: pending.tags,
                            value: MetricValue::Int(entry.histogram.len().cast_signed()),
                            kind: MetricKind::Count,
                        })
                    } else {
                        None
                    }
                }
                1 => {
                    pending.step += 1;
                    if entry.emits(HistogramBaseMetric::Min) {
                        Some(MetricFrameRef {
                            prefix: self.prefix,
                            metric: pending.metric,
                            suffix: MetricSuffix::Static(".min"),
                            tags: pending.tags,
                            value: MetricValue::Int(entry.min.cast_signed()),
                            kind: MetricKind::Timing,
                        })
                    } else {
                        None
                    }
                }
                2 => {
                    pending.step += 1;
                    if entry.emits(HistogramBaseMetric::Avg) {
                        Some(MetricFrameRef {
                            prefix: self.prefix,
                            metric: pending.metric,
                            suffix: MetricSuffix::Static(".avg"),
                            tags: pending.tags,
                            value: MetricValue::Float(entry.mean()),
                            kind: MetricKind::Timing,
                        })
                    } else {
                        None
                    }
                }
                index if index < 3 + percentile_count => {
                    pending.step += 1;
                    let percentile_index = index - 3;
                    let percentile = entry.percentiles[percentile_index];
                    Some(MetricFrameRef {
                        prefix: self.prefix,
                        metric: pending.metric,
                        suffix: MetricSuffix::Percentile(percentile),
                        tags: pending.tags,
                        value: MetricValue::Int(
                            entry
                                .histogram
                                .value_at_quantile(percentile)
                                .clamp(entry.min, entry.max)
                                .cast_signed(),
                        ),
                        kind: MetricKind::Timing,
                    })
                }
                index if index == 3 + percentile_count => {
                    pending.step += 1;
                    if entry.emits(HistogramBaseMetric::Max) {
                        Some(MetricFrameRef {
                            prefix: self.prefix,
                            metric: pending.metric,
                            suffix: MetricSuffix::Static(".max"),
                            tags: pending.tags,
                            value: MetricValue::Int(entry.max.cast_signed()),
                            kind: MetricKind::Timing,
                        })
                    } else {
                        None
                    }
                }
                _ => {
                    entry.reset();
                    return None;
                }
            };

            if let Some(frame) = frame {
                self.pending_timing = Some(pending);
                return Some(frame);
            }
        }
    }

    /// Returns next drained metric frame.
    pub fn next_frame(&mut self) -> Option<MetricFrameRef<'a>> {
        loop {
            match self.stage {
                DrainStage::Count => {
                    if let Some(frame) = self.emit_count_metric() {
                        return Some(frame);
                    }
                }
                DrainStage::Gauge => {
                    if let Some(frame) = self.emit_gauge_metric() {
                        return Some(frame);
                    }
                }
                DrainStage::GaugeLast => {
                    if let Some(frame) = self.emit_gauge_last_metric() {
                        return Some(frame);
                    }
                }
                DrainStage::Histogram => {
                    if self.pending_histogram.is_none() && !self.load_next_histogram() {
                        self.histogram_iter = None;
                        self.stage = DrainStage::Timing;
                        continue;
                    }

                    if let Some(frame) = self.emit_pending_histogram() {
                        return Some(frame);
                    }
                }
                DrainStage::Timing => {
                    if self.pending_timing.is_none() && !self.load_next_timing() {
                        self.timing_iter = None;
                        self.stage = DrainStage::Done;
                        continue;
                    }

                    if let Some(frame) = self.emit_pending_timing() {
                        return Some(frame);
                    }
                }
                DrainStage::Done => return None,
            }
        }
    }
}

#[cold]
// Exclusivity prevents mutation through DashMap's shared-reference APIs while
// frames outlive their iterator guards and continue borrowing the stored keys.
#[allow(clippy::needless_pass_by_ref_mut)]
fn drain_aggregator_frames<'a, S>(
    aggregator: &'a mut Aggregator<S>,
    prefix: &'a str,
    removals: &'a mut Vec<(DrainStage, RemoveKey)>,
) -> Frames<'a, S>
where
    S: BuildHasher + Clone,
{
    Frames {
        prefix,
        stage: DrainStage::Count,
        count_iter: Some(aggregator.count.iter()),
        gauge_iter: Some(aggregator.gauge.iter()),
        gauge_last_iter: Some(aggregator.gauge_last.iter()),
        histogram_iter: Some(aggregator.histograms.iter_mut()),
        timing_iter: Some(aggregator.timings.iter_mut()),
        keys_to_remove: removals,
        pending_histogram: None,
        pending_timing: None,
    }
}

impl<'a, S: BuildHasher + Clone> Iterator for Frames<'a, S> {
    type Item = MetricFrameRef<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_frame()
    }
}

impl<S> MetricCollectorTrait for SharedCollector<S>
where
    S: BuildHasher + Clone,
{
    type Hasher = S;

    #[inline]
    fn histogram_typed<T: RylvTags + ?Sized>(
        &self,
        metric: RylvStr<'_>,
        value: u64,
        tags: &T,
    ) -> MetricResult<()> {
        let mut guard = tags.sorted_tags();
        let aggregator = self.current_aggregator.load();
        record_histogram_in_aggregator_presorted(
            &aggregator,
            &self.histogram_configs,
            &self.default_histogram_config,
            metric,
            value,
            guard.as_mut(),
        )
        .map_err(histogram_record_error)
    }

    #[inline]
    fn timing_typed<T: RylvTags + ?Sized>(
        &self,
        metric: RylvStr<'_>,
        value: u64,
        tags: &T,
    ) -> MetricResult<()> {
        let mut guard = tags.sorted_tags();
        let aggregator = self.current_aggregator.load();
        record_timing_in_aggregator_presorted(
            &aggregator,
            &self.histogram_configs,
            &self.default_histogram_config,
            metric,
            value,
            guard.as_mut(),
        )
        .map_err(histogram_record_error)
    }

    #[inline]
    fn count_typed<T: RylvTags + ?Sized>(&self, metric: RylvStr<'_>, tags: &T) {
        self.count_add_typed(metric, 1, tags);
    }

    #[inline]
    fn count_add_typed<T: RylvTags + ?Sized>(&self, metric: RylvStr<'_>, value: i64, tags: &T) {
        let mut guard = tags.sorted_tags();
        let aggregator = self.current_aggregator.load();
        record_count_add_in_aggregator_presorted(&aggregator, metric, value, guard.as_mut());
    }

    #[inline]
    fn gauge_avg_typed<T: RylvTags + ?Sized>(&self, metric: RylvStr<'_>, value: i64, tags: &T) {
        let mut guard = tags.sorted_tags();
        let aggregator = self.current_aggregator.load();
        record_gauge_in_aggregator_presorted(&aggregator, metric, value, guard.as_mut());
    }

    #[inline]
    fn gauge_typed<T: RylvTags + ?Sized>(&self, metric: RylvStr<'_>, value: i64, tags: &T) {
        let mut guard = tags.sorted_tags();
        let aggregator = self.current_aggregator.load();
        record_gauge_last_in_aggregator_presorted(&aggregator, metric, value, guard.as_mut());
    }

    #[inline]
    fn histogram<'m, 't, TT>(
        &self,
        metric: RylvStr<'m>,
        value: u64,
        mut tags: TT,
    ) -> MetricResult<()>
    where
        TT: AsMut<[RylvTag<'t>]>,
    {
        let aggregator = self.current_aggregator.load();
        record_histogram_in_aggregator(
            &aggregator,
            &self.histogram_configs,
            &self.default_histogram_config,
            metric,
            value,
            tags.as_mut(),
        )
        .map_err(histogram_record_error)
    }

    #[inline]
    fn count<'m, 't, TT>(&self, metric: RylvStr<'m>, tags: TT)
    where
        TT: AsMut<[RylvTag<'t>]>,
    {
        self.count_add(metric, 1, tags);
    }

    #[inline]
    fn count_add<'m, 't, TT>(&self, metric: RylvStr<'m>, value: i64, mut tags: TT)
    where
        TT: AsMut<[RylvTag<'t>]>,
    {
        let aggregator = self.current_aggregator.load();
        record_count_add_in_aggregator(&aggregator, metric, value, tags.as_mut());
    }

    #[inline]
    fn gauge_avg<'m, 't, TT>(&self, metric: RylvStr<'m>, value: i64, mut tags: TT)
    where
        TT: AsMut<[RylvTag<'t>]>,
    {
        let aggregator = self.current_aggregator.load();
        record_gauge_in_aggregator(&aggregator, metric, value, tags.as_mut());
    }

    #[inline]
    fn gauge<'m, 't, TT>(&self, metric: RylvStr<'m>, value: i64, mut tags: TT)
    where
        TT: AsMut<[RylvTag<'t>]>,
    {
        let aggregator = self.current_aggregator.load();
        record_gauge_last_in_aggregator(&aggregator, metric, value, tags.as_mut());
    }

    #[inline]
    fn timing<'m, 't, TT>(&self, metric: RylvStr<'m>, value: u64, mut tags: TT) -> MetricResult<()>
    where
        TT: AsMut<[RylvTag<'t>]>,
    {
        let aggregator = self.current_aggregator.load();
        record_timing_in_aggregator(
            &aggregator,
            &self.histogram_configs,
            &self.default_histogram_config,
            metric,
            value,
            tags.as_mut(),
        )
        .map_err(histogram_record_error)
    }

    #[inline]
    fn histogram_sorted(
        &self,
        metric: RylvStr<'_>,
        value: u64,
        tags: &SortedTags<S>,
    ) -> MetricResult<()> {
        let tags = tags.for_collector(&self.hasher_builder, self.collector_id);
        let aggregator = self.current_aggregator.load();
        record_histogram_in_aggregator_sorted(
            &aggregator,
            &self.histogram_configs,
            &self.default_histogram_config,
            metric,
            value,
            &tags,
        )
        .map_err(histogram_record_error)
    }

    #[inline]
    fn count_add_sorted(&self, metric: RylvStr<'_>, value: i64, tags: &SortedTags<S>) {
        let tags = tags.for_collector(&self.hasher_builder, self.collector_id);
        let aggregator = self.current_aggregator.load();
        record_count_add_in_aggregator_sorted(&aggregator, metric, value, &tags);
    }

    #[inline]
    fn gauge_avg_sorted(&self, metric: RylvStr<'_>, value: i64, tags: &SortedTags<S>) {
        let tags = tags.for_collector(&self.hasher_builder, self.collector_id);
        let aggregator = self.current_aggregator.load();
        record_gauge_in_aggregator_sorted(&aggregator, metric, value, &tags);
    }

    #[inline]
    fn gauge_sorted(&self, metric: RylvStr<'_>, value: i64, tags: &SortedTags<S>) {
        let tags = tags.for_collector(&self.hasher_builder, self.collector_id);
        let aggregator = self.current_aggregator.load();
        record_gauge_last_in_aggregator_sorted(&aggregator, metric, value, &tags);
    }

    #[inline]
    fn timing_sorted(
        &self,
        metric: RylvStr<'_>,
        value: u64,
        tags: &SortedTags<S>,
    ) -> MetricResult<()> {
        let tags = tags.for_collector(&self.hasher_builder, self.collector_id);
        let aggregator = self.current_aggregator.load();
        record_timing_in_aggregator_sorted(
            &aggregator,
            &self.histogram_configs,
            &self.default_histogram_config,
            metric,
            value,
            &tags,
        )
        .map_err(histogram_record_error)
    }

    #[cold]
    fn prepare_metric(&self, metric: RylvStr<'_>, tags: SortedTags<S>) -> PreparedMetric<S> {
        let metric = metric.into_static();
        PreparedMetric::new_for_collector(metric, tags, &self.hasher_builder, self.collector_id)
    }

    #[cold]
    fn prepare_sorted_tags<'a>(
        &self,
        tags: impl IntoIterator<Item = RylvTag<'a>>,
    ) -> SortedTags<S> {
        SortedTags::new_for_collector(tags, &self.hasher_builder, self.collector_id)
    }

    #[inline]
    fn histogram_prepared(&self, prepared: &PreparedMetric<S>, value: u64) -> MetricResult<()> {
        let prepared = prepared.for_collector(&self.hasher_builder, self.collector_id);
        let aggregator = self.current_aggregator.load();
        record_histogram_in_aggregator_prepared(
            &aggregator,
            &self.histogram_configs,
            &self.default_histogram_config,
            &prepared,
            value,
        )
        .map_err(histogram_record_error)
    }

    #[inline]
    fn count_add_prepared(&self, prepared: &PreparedMetric<S>, value: i64) {
        let prepared = prepared.for_collector(&self.hasher_builder, self.collector_id);
        let aggregator = self.current_aggregator.load();
        record_count_add_in_aggregator_prepared(&aggregator, &prepared, value);
    }

    #[inline]
    fn gauge_avg_prepared(&self, prepared: &PreparedMetric<S>, value: i64) {
        let prepared = prepared.for_collector(&self.hasher_builder, self.collector_id);
        let aggregator = self.current_aggregator.load();
        record_gauge_in_aggregator_prepared(&aggregator, &prepared, value);
    }

    #[inline]
    fn gauge_prepared(&self, prepared: &PreparedMetric<S>, value: i64) {
        let prepared = prepared.for_collector(&self.hasher_builder, self.collector_id);
        let aggregator = self.current_aggregator.load();
        record_gauge_last_in_aggregator_prepared(&aggregator, &prepared, value);
    }

    #[inline]
    fn timing_prepared(&self, prepared: &PreparedMetric<S>, value: u64) -> MetricResult<()> {
        let prepared = prepared.for_collector(&self.hasher_builder, self.collector_id);
        let aggregator = self.current_aggregator.load();
        record_timing_in_aggregator_prepared(
            &aggregator,
            &self.histogram_configs,
            &self.default_histogram_config,
            &prepared,
            value,
        )
        .map_err(histogram_record_error)
    }
}

impl<S> MetricCollectorTrait for &SharedCollector<S>
where
    S: BuildHasher + Clone + Send + Sync + 'static,
{
    type Hasher = S;

    #[inline]
    fn histogram_typed<T: RylvTags + ?Sized>(
        &self,
        metric: RylvStr<'_>,
        value: u64,
        tags: &T,
    ) -> MetricResult<()> {
        (*self).histogram_typed(metric, value, tags)
    }

    #[inline]
    fn timing_typed<T: RylvTags + ?Sized>(
        &self,
        metric: RylvStr<'_>,
        value: u64,
        tags: &T,
    ) -> MetricResult<()> {
        (*self).timing_typed(metric, value, tags)
    }

    #[inline]
    fn count_add_typed<T: RylvTags + ?Sized>(&self, metric: RylvStr<'_>, value: i64, tags: &T) {
        (*self).count_add_typed(metric, value, tags);
    }

    #[inline]
    fn gauge_avg_typed<T: RylvTags + ?Sized>(&self, metric: RylvStr<'_>, value: i64, tags: &T) {
        (*self).gauge_avg_typed(metric, value, tags);
    }

    #[inline]
    fn gauge_typed<T: RylvTags + ?Sized>(&self, metric: RylvStr<'_>, value: i64, tags: &T) {
        (*self).gauge_typed(metric, value, tags);
    }

    #[inline]
    fn count_typed<T: RylvTags + ?Sized>(&self, metric: RylvStr<'_>, tags: &T) {
        (*self).count_typed(metric, tags);
    }

    #[inline]
    fn histogram<'m, 't, TT>(&self, metric: RylvStr<'m>, value: u64, tags: TT) -> MetricResult<()>
    where
        TT: AsMut<[RylvTag<'t>]>,
    {
        (*self).histogram(metric, value, tags)
    }

    #[inline]
    fn count<'m, 't, TT>(&self, metric: RylvStr<'m>, tags: TT)
    where
        TT: AsMut<[RylvTag<'t>]>,
    {
        (*self).count(metric, tags);
    }

    #[inline]
    fn count_add<'m, 't, TT>(&self, metric: RylvStr<'m>, value: i64, tags: TT)
    where
        TT: AsMut<[RylvTag<'t>]>,
    {
        (*self).count_add(metric, value, tags);
    }

    #[inline]
    fn gauge_avg<'m, 't, TT>(&self, metric: RylvStr<'m>, value: i64, tags: TT)
    where
        TT: AsMut<[RylvTag<'t>]>,
    {
        (*self).gauge_avg(metric, value, tags);
    }

    #[inline]
    fn gauge<'m, 't, TT>(&self, metric: RylvStr<'m>, value: i64, tags: TT)
    where
        TT: AsMut<[RylvTag<'t>]>,
    {
        (*self).gauge(metric, value, tags);
    }

    #[inline]
    fn timing<'m, 't, TT>(&self, metric: RylvStr<'m>, value: u64, tags: TT) -> MetricResult<()>
    where
        TT: AsMut<[RylvTag<'t>]>,
    {
        (*self).timing(metric, value, tags)
    }

    #[inline]
    fn histogram_sorted(
        &self,
        metric: RylvStr<'_>,
        value: u64,
        tags: &SortedTags<S>,
    ) -> MetricResult<()> {
        (*self).histogram_sorted(metric, value, tags)
    }

    #[inline]
    fn count_add_sorted(&self, metric: RylvStr<'_>, value: i64, tags: &SortedTags<S>) {
        (*self).count_add_sorted(metric, value, tags);
    }

    #[inline]
    fn gauge_avg_sorted(&self, metric: RylvStr<'_>, value: i64, tags: &SortedTags<S>) {
        (*self).gauge_avg_sorted(metric, value, tags);
    }

    #[inline]
    fn gauge_sorted(&self, metric: RylvStr<'_>, value: i64, tags: &SortedTags<S>) {
        (*self).gauge_sorted(metric, value, tags);
    }

    #[inline]
    fn timing_sorted(
        &self,
        metric: RylvStr<'_>,
        value: u64,
        tags: &SortedTags<S>,
    ) -> MetricResult<()> {
        (*self).timing_sorted(metric, value, tags)
    }

    #[cold]
    fn prepare_metric(
        &self,
        metric: RylvStr<'_>,
        tags: SortedTags<Self::Hasher>,
    ) -> PreparedMetric<Self::Hasher> {
        (*self).prepare_metric(metric, tags)
    }

    #[cold]
    fn prepare_sorted_tags<'a>(
        &self,
        tags: impl IntoIterator<Item = RylvTag<'a>>,
    ) -> SortedTags<Self::Hasher> {
        (*self).prepare_sorted_tags(tags)
    }

    #[inline]
    fn histogram_prepared(
        &self,
        prepared: &PreparedMetric<Self::Hasher>,
        value: u64,
    ) -> MetricResult<()> {
        (*self).histogram_prepared(prepared, value)
    }

    #[inline]
    fn count_add_prepared(&self, prepared: &PreparedMetric<Self::Hasher>, value: i64) {
        (*self).count_add_prepared(prepared, value);
    }

    #[inline]
    fn gauge_avg_prepared(&self, prepared: &PreparedMetric<Self::Hasher>, value: i64) {
        (*self).gauge_avg_prepared(prepared, value);
    }

    #[inline]
    fn gauge_prepared(&self, prepared: &PreparedMetric<Self::Hasher>, value: i64) {
        (*self).gauge_prepared(prepared, value);
    }

    #[inline]
    fn timing_prepared(
        &self,
        prepared: &PreparedMetric<Self::Hasher>,
        value: u64,
    ) -> MetricResult<()> {
        (*self).timing_prepared(prepared, value)
    }
}

impl<S> DrainMetricCollectorTrait for &SharedCollector<S>
where
    S: BuildHasher + Clone + Send + Sync + 'static,
{
    type Drain<'a>
        = SharedDrain<'a, S>
    where
        Self: 'a;

    #[cold]
    fn try_begin_drain(&self) -> Option<Self::Drain<'_>> {
        (*self).begin_drain()
    }
}

impl<S> DrainMetricCollectorTrait for SharedCollector<S>
where
    S: BuildHasher + Clone + Send + Sync + 'static,
{
    type Drain<'a>
        = SharedDrain<'a, S>
    where
        Self: 'a;

    #[cold]
    fn try_begin_drain(&self) -> Option<Self::Drain<'_>> {
        self.begin_drain()
    }
}

fn record_histogram_in_aggregator<S>(
    aggregator: &Aggregator<S>,
    histogram_configs: &HashMap<String, ResolvedHistogramConfig, S>,
    default_histogram_config: &ResolvedHistogramConfig,
    metric: RylvStr<'_>,
    value: u64,
    mut_tags: &mut [RylvTag<'_>],
) -> Result<(), RecordError>
where
    S: BuildHasher + Clone,
{
    mut_tags.sort_unstable();
    record_histogram_in_aggregator_presorted(
        aggregator,
        histogram_configs,
        default_histogram_config,
        metric,
        value,
        mut_tags,
    )
}

fn record_histogram_in_aggregator_presorted<S>(
    aggregator: &Aggregator<S>,
    histogram_configs: &HashMap<String, ResolvedHistogramConfig, S>,
    default_histogram_config: &ResolvedHistogramConfig,
    metric: RylvStr<'_>,
    value: u64,
    tags: &[RylvTag<'_>],
) -> Result<(), RecordError>
where
    S: BuildHasher + Clone,
{
    debug_assert!(tags.is_sorted());

    let hashmap = &aggregator.histograms;
    let lookup_key = build_lookup_key(metric, tags, hashmap);

    #[allow(clippy::cast_possible_truncation)]
    let shard = hashmap.determine_shard(lookup_key.hash as usize);
    let shard_lock = unsafe { hashmap.shards().get_unchecked(shard) };
    let mut guard = shard_lock.write();
    let search_result = guard.find_or_find_insert_slot(
        lookup_key.hash,
        |(k, _)| lookup_key.compare(k),
        |(k, _)| k.hash,
    );

    match search_result {
        Ok(bucket) => unsafe { bucket.as_mut() }.1.get_mut().record(value),
        Err(insert_slot) => {
            let histogram_config = histogram_configs
                .get(lookup_key.metric.as_ref())
                .unwrap_or(default_histogram_config);
            if let Some(mut v) =
                aggregator.get_histogram(histogram_config.pool_id(), histogram_config)
            {
                let result = v.record(value);
                if result.is_ok() {
                    let agg_key = lookup_key.into_key();
                    unsafe {
                        guard.insert_in_slot(
                            agg_key.hash,
                            insert_slot,
                            (agg_key, SharedValue::new(v)),
                        );
                    }
                } else {
                    // The value was rejected: the wrapper stays empty, so it is
                    // recycled instead of being inserted into the map.
                    aggregator.recycle_histogram(v);
                }
                drop(guard);
                return result;
            }
            Ok(())
        }
    }
}

fn record_histogram_in_aggregator_sorted<S>(
    aggregator: &Aggregator<S>,
    histogram_configs: &HashMap<String, ResolvedHistogramConfig, S>,
    default_histogram_config: &ResolvedHistogramConfig,
    metric: RylvStr<'_>,
    value: u64,
    sorted_tags: &SortedTags<S>,
) -> Result<(), RecordError>
where
    S: BuildHasher + Clone,
{
    let hashmap = &aggregator.histograms;
    let hash = combine_metric_tags_hash(hashmap.hasher(), metric.as_ref(), sorted_tags.tags_hash());
    let lookup_key = LookupKeySorted {
        metric,
        sorted_tags,
        hash,
    };

    #[allow(clippy::cast_possible_truncation)]
    let shard = hashmap.determine_shard(lookup_key.hash as usize);
    let shard_lock = unsafe { hashmap.shards().get_unchecked(shard) };
    let mut guard = shard_lock.write();
    let search_result = guard.find_or_find_insert_slot(
        lookup_key.hash,
        |(k, _)| lookup_key.compare(k),
        |(k, _)| k.hash,
    );

    match search_result {
        Ok(bucket) => unsafe { bucket.as_mut() }.1.get_mut().record(value),
        Err(insert_slot) => {
            let histogram_config = histogram_configs
                .get(lookup_key.metric.as_ref())
                .unwrap_or(default_histogram_config);
            if let Some(mut v) =
                aggregator.get_histogram(histogram_config.pool_id(), histogram_config)
            {
                let result = v.record(value);
                if result.is_ok() {
                    let agg_key = lookup_key.into_key();
                    unsafe {
                        guard.insert_in_slot(
                            agg_key.hash,
                            insert_slot,
                            (agg_key, SharedValue::new(v)),
                        );
                    }
                } else {
                    // The value was rejected: the wrapper stays empty, so it is
                    // recycled instead of being inserted into the map.
                    aggregator.recycle_histogram(v);
                }
                drop(guard);
                return result;
            }
            Ok(())
        }
    }
}

fn record_histogram_in_aggregator_prepared<S>(
    aggregator: &Aggregator<S>,
    histogram_configs: &HashMap<String, ResolvedHistogramConfig, S>,
    default_histogram_config: &ResolvedHistogramConfig,
    prepared: &PreparedMetric<S>,
    value: u64,
) -> Result<(), RecordError>
where
    S: BuildHasher + Clone,
{
    let hashmap = &aggregator.histograms;
    let entry_id = prepared.prepared_id();
    #[allow(clippy::cast_possible_truncation)]
    let shard = hashmap.determine_shard(prepared.hash() as usize);
    let shard_lock = unsafe { hashmap.shards().get_unchecked(shard) };
    let mut guard = shard_lock.write();
    let search_result =
        guard.find_or_find_insert_slot(prepared.hash(), |(k, _)| k.id == entry_id, |(k, _)| k.hash);

    match search_result {
        Ok(bucket) => unsafe { bucket.as_mut() }.1.get_mut().record(value),
        Err(insert_slot) => {
            if let Some(bucket) = guard.find(prepared.hash(), |(k, _)| {
                match_prepared_signature(k, prepared)
            }) {
                let (_, hist) = unsafe { bucket.as_mut() };
                return hist.get_mut().record(value);
            }

            let histogram_config = histogram_configs
                .get(prepared.metric().as_ref())
                .unwrap_or(default_histogram_config);
            if let Some(mut v) =
                aggregator.get_histogram(histogram_config.pool_id(), histogram_config)
            {
                let result = v.record(value);
                if result.is_ok() {
                    let agg_key = to_agg_entry_key(prepared);
                    unsafe {
                        guard.insert_in_slot(
                            agg_key.hash,
                            insert_slot,
                            (agg_key, SharedValue::new(v)),
                        );
                    }
                } else {
                    // The value was rejected: the wrapper stays empty, so it is
                    // recycled instead of being inserted into the map.
                    aggregator.recycle_histogram(v);
                }
                drop(guard);
                return result;
            }
            Ok(())
        }
    }
}

fn record_timing_in_aggregator<S>(
    aggregator: &Aggregator<S>,
    histogram_configs: &HashMap<String, ResolvedHistogramConfig, S>,
    default_histogram_config: &ResolvedHistogramConfig,
    metric: RylvStr<'_>,
    value: u64,
    mut_tags: &mut [RylvTag<'_>],
) -> Result<(), RecordError>
where
    S: BuildHasher + Clone,
{
    mut_tags.sort_unstable();
    record_timing_in_aggregator_presorted(
        aggregator,
        histogram_configs,
        default_histogram_config,
        metric,
        value,
        mut_tags,
    )
}

fn record_timing_in_aggregator_presorted<S>(
    aggregator: &Aggregator<S>,
    histogram_configs: &HashMap<String, ResolvedHistogramConfig, S>,
    default_histogram_config: &ResolvedHistogramConfig,
    metric: RylvStr<'_>,
    value: u64,
    tags: &[RylvTag<'_>],
) -> Result<(), RecordError>
where
    S: BuildHasher + Clone,
{
    debug_assert!(tags.is_sorted());

    let hashmap = &aggregator.timings;
    let lookup_key = build_lookup_key(metric, tags, hashmap);

    #[allow(clippy::cast_possible_truncation)]
    let shard = hashmap.determine_shard(lookup_key.hash as usize);
    let shard_lock = unsafe { hashmap.shards().get_unchecked(shard) };
    let mut guard = shard_lock.write();
    let search_result = guard.find_or_find_insert_slot(
        lookup_key.hash,
        |(k, _)| lookup_key.compare(k),
        |(k, _)| k.hash,
    );

    match search_result {
        Ok(bucket) => unsafe { bucket.as_mut() }.1.get_mut().record(value),
        Err(insert_slot) => {
            let histogram_config = histogram_configs
                .get(lookup_key.metric.as_ref())
                .unwrap_or(default_histogram_config);
            if let Some(mut v) =
                aggregator.get_histogram(histogram_config.pool_id(), histogram_config)
            {
                let result = v.record(value);
                if result.is_ok() {
                    let agg_key = lookup_key.into_key();
                    unsafe {
                        guard.insert_in_slot(
                            agg_key.hash,
                            insert_slot,
                            (agg_key, SharedValue::new(v)),
                        );
                    }
                } else {
                    // The value was rejected: the wrapper stays empty, so it is
                    // recycled instead of being inserted into the map.
                    aggregator.recycle_histogram(v);
                }
                drop(guard);
                return result;
            }
            Ok(())
        }
    }
}

fn record_timing_in_aggregator_sorted<S>(
    aggregator: &Aggregator<S>,
    histogram_configs: &HashMap<String, ResolvedHistogramConfig, S>,
    default_histogram_config: &ResolvedHistogramConfig,
    metric: RylvStr<'_>,
    value: u64,
    sorted_tags: &SortedTags<S>,
) -> Result<(), RecordError>
where
    S: BuildHasher + Clone,
{
    let hashmap = &aggregator.timings;
    let hash = combine_metric_tags_hash(hashmap.hasher(), metric.as_ref(), sorted_tags.tags_hash());
    let lookup_key = LookupKeySorted {
        metric,
        sorted_tags,
        hash,
    };

    #[allow(clippy::cast_possible_truncation)]
    let shard = hashmap.determine_shard(lookup_key.hash as usize);
    let shard_lock = unsafe { hashmap.shards().get_unchecked(shard) };
    let mut guard = shard_lock.write();
    let search_result = guard.find_or_find_insert_slot(
        lookup_key.hash,
        |(k, _)| lookup_key.compare(k),
        |(k, _)| k.hash,
    );

    match search_result {
        Ok(bucket) => unsafe { bucket.as_mut() }.1.get_mut().record(value),
        Err(insert_slot) => {
            let histogram_config = histogram_configs
                .get(lookup_key.metric.as_ref())
                .unwrap_or(default_histogram_config);
            if let Some(mut v) =
                aggregator.get_histogram(histogram_config.pool_id(), histogram_config)
            {
                let result = v.record(value);
                if result.is_ok() {
                    let agg_key = lookup_key.into_key();
                    unsafe {
                        guard.insert_in_slot(
                            agg_key.hash,
                            insert_slot,
                            (agg_key, SharedValue::new(v)),
                        );
                    }
                } else {
                    // The value was rejected: the wrapper stays empty, so it is
                    // recycled instead of being inserted into the map.
                    aggregator.recycle_histogram(v);
                }
                drop(guard);
                return result;
            }
            Ok(())
        }
    }
}

fn record_timing_in_aggregator_prepared<S>(
    aggregator: &Aggregator<S>,
    histogram_configs: &HashMap<String, ResolvedHistogramConfig, S>,
    default_histogram_config: &ResolvedHistogramConfig,
    prepared: &PreparedMetric<S>,
    value: u64,
) -> Result<(), RecordError>
where
    S: BuildHasher + Clone,
{
    let hashmap = &aggregator.timings;
    let entry_id = prepared.prepared_id();
    #[allow(clippy::cast_possible_truncation)]
    let shard = hashmap.determine_shard(prepared.hash() as usize);
    let shard_lock = unsafe { hashmap.shards().get_unchecked(shard) };
    let mut guard = shard_lock.write();
    let search_result =
        guard.find_or_find_insert_slot(prepared.hash(), |(k, _)| k.id == entry_id, |(k, _)| k.hash);

    match search_result {
        Ok(bucket) => unsafe { bucket.as_mut() }.1.get_mut().record(value),
        Err(insert_slot) => {
            if let Some(bucket) = guard.find(prepared.hash(), |(k, _)| {
                match_prepared_signature(k, prepared)
            }) {
                let (_, hist) = unsafe { bucket.as_mut() };
                return hist.get_mut().record(value);
            }

            let histogram_config = histogram_configs
                .get(prepared.metric().as_ref())
                .unwrap_or(default_histogram_config);
            if let Some(mut v) =
                aggregator.get_histogram(histogram_config.pool_id(), histogram_config)
            {
                let result = v.record(value);
                if result.is_ok() {
                    let agg_key = to_agg_entry_key(prepared);
                    unsafe {
                        guard.insert_in_slot(
                            agg_key.hash,
                            insert_slot,
                            (agg_key, SharedValue::new(v)),
                        );
                    }
                } else {
                    // The value was rejected: the wrapper stays empty, so it is
                    // recycled instead of being inserted into the map.
                    aggregator.recycle_histogram(v);
                }
                drop(guard);
                return result;
            }
            Ok(())
        }
    }
}

fn saturating_add_atomic(counter: &AtomicI64, value: i64) {
    let mut current = counter.load(Ordering::Relaxed);
    loop {
        match counter.compare_exchange_weak(
            current,
            current.saturating_add(value),
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => return,
            Err(actual) => current = actual,
        }
    }
}

fn record_count_add_in_aggregator<S>(
    aggregator: &Aggregator<S>,
    metric: RylvStr<'_>,
    value: i64,
    mut_tags: &mut [RylvTag<'_>],
) where
    S: BuildHasher + Clone,
{
    mut_tags.sort_unstable();
    record_count_add_in_aggregator_presorted(aggregator, metric, value, mut_tags);
}

fn record_count_add_in_aggregator_presorted<S>(
    aggregator: &Aggregator<S>,
    metric: RylvStr<'_>,
    value: i64,
    tags: &[RylvTag<'_>],
) where
    S: BuildHasher + Clone,
{
    debug_assert!(tags.is_sorted());
    let _ = add_or_insert_entry_read_first(
        metric,
        tags,
        value,
        &aggregator.count,
        |v, value| {
            saturating_add_atomic(v, value);
            Ok(())
        },
        || Some(AtomicI64::new(0)),
    );
}

fn record_count_add_in_aggregator_sorted<S>(
    aggregator: &Aggregator<S>,
    metric: RylvStr<'_>,
    value: i64,
    sorted_tags: &SortedTags<S>,
) where
    S: BuildHasher + Clone,
{
    let _ = add_or_insert_entry_read_first_sorted(
        metric,
        sorted_tags,
        value,
        &aggregator.count,
        |v, value| {
            saturating_add_atomic(v, value);
            Ok(())
        },
        || Some(AtomicI64::new(0)),
    );
}

fn record_count_add_in_aggregator_prepared<S>(
    aggregator: &Aggregator<S>,
    prepared: &PreparedMetric<S>,
    value: i64,
) where
    S: BuildHasher + Clone,
{
    let _ = add_or_insert_entry_read_first_prepared(
        prepared,
        value,
        &aggregator.count,
        |v, value| {
            saturating_add_atomic(v, value);
            Ok(())
        },
        || Some(AtomicI64::new(0)),
    );
}

fn record_gauge_in_aggregator<S>(
    aggregator: &Aggregator<S>,
    metric: RylvStr<'_>,
    value: i64,
    mut_tags: &mut [RylvTag<'_>],
) where
    S: BuildHasher + Clone,
{
    mut_tags.sort_unstable();
    record_gauge_in_aggregator_presorted(aggregator, metric, value, mut_tags);
}

fn record_gauge_in_aggregator_presorted<S>(
    aggregator: &Aggregator<S>,
    metric: RylvStr<'_>,
    value: i64,
    tags: &[RylvTag<'_>],
) where
    S: BuildHasher + Clone,
{
    debug_assert!(tags.is_sorted());
    let _ = add_or_insert_entry_read_first(
        metric,
        tags,
        value,
        &aggregator.gauge,
        |v, value| {
            v.count.fetch_add(1, Ordering::Relaxed);
            v.record(value);
            Ok(())
        },
        || Some(GaugeState::empty()),
    );
}

fn record_gauge_in_aggregator_sorted<S>(
    aggregator: &Aggregator<S>,
    metric: RylvStr<'_>,
    value: i64,
    sorted_tags: &SortedTags<S>,
) where
    S: BuildHasher + Clone,
{
    let _ = add_or_insert_entry_read_first_sorted(
        metric,
        sorted_tags,
        value,
        &aggregator.gauge,
        |v, value| {
            v.count.fetch_add(1, Ordering::Relaxed);
            v.record(value);
            Ok(())
        },
        || Some(GaugeState::empty()),
    );
}

fn record_gauge_in_aggregator_prepared<S>(
    aggregator: &Aggregator<S>,
    prepared: &PreparedMetric<S>,
    value: i64,
) where
    S: BuildHasher + Clone,
{
    let _ = add_or_insert_entry_read_first_prepared(
        prepared,
        value,
        &aggregator.gauge,
        |v, value| {
            v.count.fetch_add(1, Ordering::Relaxed);
            v.record(value);
            Ok(())
        },
        || Some(GaugeState::empty()),
    );
}

fn record_gauge_last_in_aggregator<S>(
    aggregator: &Aggregator<S>,
    metric: RylvStr<'_>,
    value: i64,
    mut_tags: &mut [RylvTag<'_>],
) where
    S: BuildHasher + Clone,
{
    mut_tags.sort_unstable();
    record_gauge_last_in_aggregator_presorted(aggregator, metric, value, mut_tags);
}

fn record_gauge_last_in_aggregator_presorted<S>(
    aggregator: &Aggregator<S>,
    metric: RylvStr<'_>,
    value: i64,
    tags: &[RylvTag<'_>],
) where
    S: BuildHasher + Clone,
{
    debug_assert!(tags.is_sorted());
    let _ = add_or_insert_entry_read_first(
        metric,
        tags,
        value,
        &aggregator.gauge_last,
        |v, value| {
            v.store(value);
            Ok(())
        },
        || Some(GaugeLastState::empty()),
    );
}

fn record_gauge_last_in_aggregator_sorted<S>(
    aggregator: &Aggregator<S>,
    metric: RylvStr<'_>,
    value: i64,
    sorted_tags: &SortedTags<S>,
) where
    S: BuildHasher + Clone,
{
    let _ = add_or_insert_entry_read_first_sorted(
        metric,
        sorted_tags,
        value,
        &aggregator.gauge_last,
        |v, value| {
            v.store(value);
            Ok(())
        },
        || Some(GaugeLastState::empty()),
    );
}

fn record_gauge_last_in_aggregator_prepared<S>(
    aggregator: &Aggregator<S>,
    prepared: &PreparedMetric<S>,
    value: i64,
) where
    S: BuildHasher + Clone,
{
    let _ = add_or_insert_entry_read_first_prepared(
        prepared,
        value,
        &aggregator.gauge_last,
        |v, value| {
            v.store(value);
            Ok(())
        },
        || Some(GaugeLastState::empty()),
    );
}

#[cfg(test)]
mod quint_conformance;

#[cfg(test)]
mod tests {
    use super::{
        drain_aggregator_frames, record_count_add_in_aggregator,
        record_count_add_in_aggregator_prepared, record_count_add_in_aggregator_sorted,
        record_gauge_in_aggregator, record_gauge_in_aggregator_prepared,
        record_gauge_in_aggregator_sorted, record_gauge_last_in_aggregator,
        record_gauge_last_in_aggregator_prepared, record_gauge_last_in_aggregator_sorted,
        record_histogram_in_aggregator, record_histogram_in_aggregator_prepared,
        record_histogram_in_aggregator_sorted, record_timing_in_aggregator,
        record_timing_in_aggregator_prepared, record_timing_in_aggregator_sorted, remove_from_map,
        GaugeLastState, SharedCollector, SharedCollectorOptions,
    };
    use crate::dogstats::aggregator::Aggregator;
    use crate::dogstats::collector::{
        DrainMetricCollectorTrait, MetricDrain, MetricKind, MetricSuffix,
    };
    use crate::dogstats::format::format_value;
    use crate::dogstats::histogram_config::{resolve_histogram_configs, HistogramConfig};
    use crate::{MetricCollectorTrait, RylvStr, RylvTag};
    use itoa::Buffer;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    fn percentile_suffix(percentile: f64) -> String {
        let mut percentile_number = (percentile * 100.0).to_string();
        if percentile_number.contains('.') {
            while percentile_number.ends_with('0') {
                percentile_number.pop();
            }
            if percentile_number.ends_with('.') {
                percentile_number.pop();
            }
        }
        format!(".{percentile_number}percentile")
    }

    fn drain_to_lines(mut drain: impl MetricDrain) -> Vec<String> {
        let mut lines = Vec::new();
        let mut int_buffer = Buffer::new();
        let mut float_buffer = String::with_capacity(32);
        for frame in drain.frames() {
            let mut metric = String::new();
            metric.push_str(frame.prefix);
            metric.push_str(frame.metric);
            match frame.suffix {
                MetricSuffix::None => {}
                MetricSuffix::Static(suffix) => metric.push_str(suffix),
                MetricSuffix::Percentile(percentile) => {
                    metric.push_str(percentile_suffix(percentile).as_str());
                }
            }
            let metric_type = match frame.kind {
                MetricKind::Count => "c",
                MetricKind::GaugeAvg | MetricKind::Gauge | MetricKind::Timing => "g",
            };
            let value = format_value(frame.value, &mut int_buffer, &mut float_buffer);
            if frame.tags.is_empty() {
                lines.push(format!("{metric}:{value}|{metric_type}\n"));
            } else {
                lines.push(format!("{metric}:{value}|{metric_type}|#{}\n", frame.tags));
            }
        }
        lines.sort_unstable();
        lines
    }

    #[test]
    fn gauge_last_state_handles_concurrent_store_and_take() {
        let state = Arc::new(GaugeLastState::empty());
        let done = Arc::new(AtomicBool::new(false));
        let drain_state = Arc::clone(&state);
        let drain_done = Arc::clone(&done);
        let drainer = std::thread::spawn(move || {
            while !drain_done.load(Ordering::Acquire) {
                let _ = drain_state.take();
                std::thread::yield_now();
            }
        });

        let writers: Vec<_> = (0..4)
            .map(|worker| {
                let state = Arc::clone(&state);
                std::thread::spawn(move || {
                    for value in 0..1_000 {
                        state.store((worker << 32) | value);
                    }
                })
            })
            .collect();

        for writer in writers {
            writer.join().unwrap();
        }
        done.store(true, Ordering::Release);
        drainer.join().unwrap();

        state.store(i64::MAX);
        assert_eq!(state.take(), Some(i64::MAX));
        assert_eq!(state.take(), None);
    }

    #[test]
    fn count_stays_valid_while_another_thread_grows_its_shard() {
        let collector = Arc::new(SharedCollector::default());
        let hot_tag = RylvTag::from_static("k:v");
        let sorted_tags = collector.prepare_sorted_tags([hot_tag.clone()]);
        collector.count(RylvStr::from_static("hot"), &mut [hot_tag.clone()]);
        collector.count_add_sorted(RylvStr::from_static("hot.sorted"), 1, &sorted_tags);

        let cold_collector = Arc::clone(&collector);
        let inserter = std::thread::spawn(move || {
            let mut no_tags: [RylvTag<'static>; 0] = [];
            for i in 0..120 {
                let name = format!("cold.{i}");
                cold_collector.count(RylvStr::from(name.as_str()), &mut no_tags);
            }
        });

        for _ in 0..150 {
            collector.count(RylvStr::from_static("hot"), &mut [hot_tag.clone()]);
            collector.count_add_sorted(RylvStr::from_static("hot.sorted"), 1, &sorted_tags);
        }
        inserter.join().unwrap();

        let lines = drain_metrics_now(&collector);
        assert!(lines.contains(&"hot:151|c|#k:v\n".to_string()));
        assert!(lines.contains(&"hot.sorted:151|c|#k:v\n".to_string()));
    }

    #[test]
    fn foreign_sorted_and_prepared_keys_join_the_local_series() {
        let source = SharedCollector::default();
        let target = SharedCollector::default();
        let foreign_tags = source.prepare_sorted_tags([RylvTag::from_static("env:test")]);
        let local_tags = target.prepare_sorted_tags([RylvTag::from_static("env:test")]);
        assert_ne!(foreign_tags.tags_hash(), local_tags.tags_hash());

        let foreign_prepared =
            source.prepare_metric(RylvStr::from_static("cross.count"), foreign_tags.clone());
        let direct_tags = crate::SortedTags::new(
            [RylvTag::from_static("env:test")],
            &std::hash::RandomState::new(),
        );
        let direct_prepared = crate::PreparedMetric::new(
            RylvStr::from_static("cross.count"),
            foreign_tags.clone(),
            0,
        );
        let rebound_prepared =
            target.prepare_metric(RylvStr::from_static("cross.count"), foreign_tags.clone());
        let foreign_gauge_avg = source.prepare_metric(
            RylvStr::from_static("cross.gauge_avg"),
            foreign_tags.clone(),
        );
        let foreign_gauge =
            source.prepare_metric(RylvStr::from_static("cross.gauge"), foreign_tags.clone());
        let foreign_histogram = source.prepare_metric(
            RylvStr::from_static("cross.histogram"),
            foreign_tags.clone(),
        );
        let foreign_timing =
            source.prepare_metric(RylvStr::from_static("cross.timing"), foreign_tags.clone());

        target.count(
            RylvStr::from_static("cross.count"),
            &mut [RylvTag::from_static("env:test")],
        );
        target.count_add_sorted(RylvStr::from_static("cross.count"), 2, &foreign_tags);
        target.count_add_sorted(RylvStr::from_static("cross.count"), 5, &direct_tags);
        target.count_add_prepared(&foreign_prepared, 3);
        target.count_add_prepared(&direct_prepared, 5);
        target.count_add_prepared(&rebound_prepared, 4);
        target.gauge_avg(
            RylvStr::from_static("cross.gauge_avg"),
            10,
            &mut [RylvTag::from_static("env:test")],
        );
        target.gauge_avg_sorted(RylvStr::from_static("cross.gauge_avg"), 20, &foreign_tags);
        target.gauge_avg_prepared(&foreign_gauge_avg, 30);
        target.gauge(
            RylvStr::from_static("cross.gauge"),
            10,
            &mut [RylvTag::from_static("env:test")],
        );
        target.gauge_sorted(RylvStr::from_static("cross.gauge"), 20, &foreign_tags);
        target.gauge_prepared(&foreign_gauge, 30);
        target
            .histogram(
                RylvStr::from_static("cross.histogram"),
                10,
                &mut [RylvTag::from_static("env:test")],
            )
            .unwrap();
        target
            .histogram_sorted(RylvStr::from_static("cross.histogram"), 20, &foreign_tags)
            .unwrap();
        target.histogram_prepared(&foreign_histogram, 30).unwrap();
        target
            .timing(
                RylvStr::from_static("cross.timing"),
                10,
                &mut [RylvTag::from_static("env:test")],
            )
            .unwrap();
        target
            .timing_sorted(RylvStr::from_static("cross.timing"), 20, &foreign_tags)
            .unwrap();
        target.timing_prepared(&foreign_timing, 30).unwrap();

        let lines = drain_metrics_now(&target);
        assert!(lines.contains(&"cross.count:20|c|#env:test\n".to_string()));
        assert!(lines.contains(&"cross.gauge_avg:20|g|#env:test\n".to_string()));
        assert!(lines.contains(&"cross.gauge:30|g|#env:test\n".to_string()));
        for metric in ["cross.histogram", "cross.timing"] {
            assert!(lines.contains(&format!("{metric}.count:3|c|#env:test\n")));
            assert!(lines.contains(&format!("{metric}.min:10|g|#env:test\n")));
            assert!(lines.contains(&format!("{metric}.max:30|g|#env:test\n")));
        }
        assert_eq!(
            lines
                .iter()
                .filter(|line| line.starts_with("cross.count:"))
                .count(),
            1
        );
    }

    fn frames_to_lines<S>(mut frames: super::Frames<'_, S>) -> Vec<String>
    where
        S: std::hash::BuildHasher + Clone,
    {
        let mut lines = Vec::new();
        let mut int_buffer = Buffer::new();
        let mut float_buffer = String::with_capacity(32);
        while let Some(frame) = frames.next_frame() {
            let mut metric = String::new();
            metric.push_str(frame.prefix);
            metric.push_str(frame.metric);
            match frame.suffix {
                MetricSuffix::None => {}
                MetricSuffix::Static(suffix) => metric.push_str(suffix),
                MetricSuffix::Percentile(percentile) => {
                    metric.push_str(percentile_suffix(percentile).as_str());
                }
            }
            let metric_type = match frame.kind {
                MetricKind::Count => "c",
                MetricKind::GaugeAvg | MetricKind::Gauge | MetricKind::Timing => "g",
            };
            let value = format_value(frame.value, &mut int_buffer, &mut float_buffer);
            if frame.tags.is_empty() {
                lines.push(format!("{metric}:{value}|{metric_type}\n"));
            } else {
                lines.push(format!("{metric}:{value}|{metric_type}|#{}\n", frame.tags));
            }
        }
        lines.sort_unstable();
        lines
    }

    fn drain_metrics_now<S>(collector: &SharedCollector<S>) -> Vec<String>
    where
        S: std::hash::BuildHasher + Clone + Send + Sync + 'static,
    {
        for _ in 0..8 {
            if let Some(drain) = collector.try_begin_drain() {
                return drain_to_lines(drain);
            }
        }
        panic!("unable to acquire drain ownership");
    }

    fn assert_reference_lines(lines: &[String]) {
        assert_eq!(
            lines,
            &[
                "ref.latency.95percentile:60|g|#a:1,b:2\n".to_string(),
                "ref.latency.99percentile:60|g|#a:1,b:2\n".to_string(),
                "ref.latency.avg:50|g|#a:1,b:2\n".to_string(),
                "ref.latency.count:2|c|#a:1,b:2\n".to_string(),
                "ref.latency.max:60|g|#a:1,b:2\n".to_string(),
                "ref.latency.min:40|g|#a:1,b:2\n".to_string(),
                "ref.load:15|g|#a:1,b:2\n".to_string(),
                "ref.requests:5|c|#a:1,b:2\n".to_string(),
            ]
        );
    }

    fn assert_timing_reference_lines(lines: &[String]) {
        assert_eq!(
            lines,
            &[
                "ref.duration.95percentile:60|g|#a:1,b:2\n".to_string(),
                "ref.duration.99percentile:60|g|#a:1,b:2\n".to_string(),
                "ref.duration.avg:50|g|#a:1,b:2\n".to_string(),
                "ref.duration.count:2|c|#a:1,b:2\n".to_string(),
                "ref.duration.max:60|g|#a:1,b:2\n".to_string(),
                "ref.duration.min:40|g|#a:1,b:2\n".to_string(),
            ]
        );
    }

    fn record_all_helper_variants(collector: &SharedCollector, aggregator: &Aggregator) {
        let sorted = collector
            .prepare_sorted_tags([RylvTag::from_static("b:2"), RylvTag::from_static("a:1")]);
        let prepared_count_a =
            collector.prepare_metric(RylvStr::from_static("requests_prepared"), sorted.clone());
        let prepared_count_b =
            collector.prepare_metric(RylvStr::from_static("requests_prepared"), sorted.clone());
        let prepared_gauge_a =
            collector.prepare_metric(RylvStr::from_static("load_prepared"), sorted.clone());
        let prepared_gauge_b =
            collector.prepare_metric(RylvStr::from_static("load_prepared"), sorted.clone());
        let prepared_hist_a =
            collector.prepare_metric(RylvStr::from_static("latency_prepared"), sorted.clone());
        let prepared_hist_b =
            collector.prepare_metric(RylvStr::from_static("latency_prepared"), sorted);

        record_count_add_in_aggregator(
            aggregator,
            RylvStr::from_static("requests"),
            2,
            &mut [RylvTag::from_static("b:2"), RylvTag::from_static("a:1")],
        );
        record_count_add_in_aggregator_sorted(
            aggregator,
            RylvStr::from_static("requests_sorted"),
            3,
            prepared_count_a.tags(),
        );
        record_count_add_in_aggregator_prepared(aggregator, &prepared_count_a, 4);
        record_count_add_in_aggregator_prepared(aggregator, &prepared_count_b, 5);

        record_gauge_in_aggregator(
            aggregator,
            RylvStr::from_static("load"),
            10,
            &mut [RylvTag::from_static("b:2"), RylvTag::from_static("a:1")],
        );
        record_gauge_in_aggregator_sorted(
            aggregator,
            RylvStr::from_static("load_sorted"),
            20,
            prepared_gauge_a.tags(),
        );
        record_gauge_in_aggregator_prepared(aggregator, &prepared_gauge_a, 30);
        record_gauge_in_aggregator_prepared(aggregator, &prepared_gauge_b, 50);

        let _ = record_histogram_in_aggregator(
            aggregator,
            &collector.histogram_configs,
            &collector.default_histogram_config,
            RylvStr::from_static("latency"),
            40,
            &mut [RylvTag::from_static("b:2"), RylvTag::from_static("a:1")],
        );
        let _ = record_histogram_in_aggregator_sorted(
            aggregator,
            &collector.histogram_configs,
            &collector.default_histogram_config,
            RylvStr::from_static("latency_sorted"),
            50,
            prepared_hist_a.tags(),
        );
        let _ = record_histogram_in_aggregator_prepared(
            aggregator,
            &collector.histogram_configs,
            &collector.default_histogram_config,
            &prepared_hist_a,
            60,
        );
        let _ = record_histogram_in_aggregator_prepared(
            aggregator,
            &collector.histogram_configs,
            &collector.default_histogram_config,
            &prepared_hist_b,
            70,
        );
    }

    #[test]
    fn shared_collector_drains_sorted_and_prepared_metrics() {
        let collector = SharedCollector::new(SharedCollectorOptions {
            stats_prefix: "sans.".to_string(),
            ..Default::default()
        });

        let sorted = collector
            .prepare_sorted_tags([RylvTag::from_static("b:2"), RylvTag::from_static("a:1")]);
        let prepared_count =
            collector.prepare_metric(RylvStr::from_static("requests"), sorted.clone());
        let prepared_gauge = collector.prepare_metric(RylvStr::from_static("load"), sorted.clone());
        let prepared_hist =
            collector.prepare_metric(RylvStr::from_static("latency"), sorted.clone());

        collector.count_add_sorted(RylvStr::from_static("requests"), 2, &sorted);
        collector.count_add_prepared(&prepared_count, 3);
        collector.gauge_avg_sorted(RylvStr::from_static("load"), 10, &sorted);
        collector.gauge_avg_prepared(&prepared_gauge, 20);
        let _ = collector.histogram_sorted(RylvStr::from_static("latency"), 40, &sorted);
        let _ = collector.histogram_prepared(&prepared_hist, 60);

        assert_eq!(
            drain_metrics_now(&collector),
            vec![
                "sans.latency.95percentile:60|g|#a:1,b:2\n".to_string(),
                "sans.latency.99percentile:60|g|#a:1,b:2\n".to_string(),
                "sans.latency.avg:50|g|#a:1,b:2\n".to_string(),
                "sans.latency.count:2|c|#a:1,b:2\n".to_string(),
                "sans.latency.max:60|g|#a:1,b:2\n".to_string(),
                "sans.latency.min:40|g|#a:1,b:2\n".to_string(),
                "sans.load:15|g|#a:1,b:2\n".to_string(),
                "sans.requests:5|c|#a:1,b:2\n".to_string(),
            ]
        );
        assert_eq!(drain_metrics_now(&collector), Vec::<String>::new());
    }

    #[test]
    fn shared_collector_count_saturates_at_i64_extremes() {
        let collector = SharedCollector::new(SharedCollectorOptions {
            stats_prefix: "sat.".to_string(),
            ..Default::default()
        });

        let sorted = collector
            .prepare_sorted_tags([RylvTag::from_static("b:2"), RylvTag::from_static("a:1")]);
        let prepared_max =
            collector.prepare_metric(RylvStr::from_static("prep_max"), sorted.clone());
        let prepared_min =
            collector.prepare_metric(RylvStr::from_static("prep_min"), sorted.clone());

        // Normal path: MAX + 1 and MIN - 1 clamp instead of wrapping around.
        collector.count_add(
            RylvStr::from_static("plain_max"),
            i64::MAX,
            &mut [RylvTag::from_static("a:1")],
        );
        collector.count_add(
            RylvStr::from_static("plain_max"),
            1,
            &mut [RylvTag::from_static("a:1")],
        );
        collector.count_add(
            RylvStr::from_static("plain_min"),
            i64::MIN,
            &mut [RylvTag::from_static("a:1")],
        );
        collector.count_add(
            RylvStr::from_static("plain_min"),
            -1,
            &mut [RylvTag::from_static("a:1")],
        );

        // Sorted path.
        collector.count_add_sorted(RylvStr::from_static("sorted_max"), i64::MAX, &sorted);
        collector.count_add_sorted(RylvStr::from_static("sorted_max"), 1, &sorted);
        collector.count_add_sorted(RylvStr::from_static("sorted_min"), i64::MIN, &sorted);
        collector.count_add_sorted(RylvStr::from_static("sorted_min"), -1, &sorted);

        // Prepared path.
        collector.count_add_prepared(&prepared_max, i64::MAX);
        collector.count_add_prepared(&prepared_max, 1);
        collector.count_add_prepared(&prepared_min, i64::MIN);
        collector.count_add_prepared(&prepared_min, -1);

        assert_eq!(
            drain_metrics_now(&collector),
            vec![
                "sat.plain_max:9223372036854775807|c|#a:1\n".to_string(),
                "sat.plain_min:-9223372036854775808|c|#a:1\n".to_string(),
                "sat.prep_max:9223372036854775807|c|#a:1,b:2\n".to_string(),
                "sat.prep_min:-9223372036854775808|c|#a:1,b:2\n".to_string(),
                "sat.sorted_max:9223372036854775807|c|#a:1,b:2\n".to_string(),
                "sat.sorted_min:-9223372036854775808|c|#a:1,b:2\n".to_string(),
            ]
        );
        assert_eq!(drain_metrics_now(&collector), Vec::<String>::new());
    }

    #[test]
    fn shared_try_begin_drain_returns_none_while_previous_arc_is_held() {
        let collector = SharedCollector::new(SharedCollectorOptions::default());
        collector.count(
            RylvStr::from_static("requests"),
            &mut [RylvTag::from_static("scope:test")],
        );

        let held = collector.current_aggregator.load_full();
        assert!(collector.try_begin_drain().is_none());
        drop(held);

        assert_eq!(
            drain_metrics_now(&collector),
            vec!["requests:1|c|#scope:test\n".to_string()]
        );
    }

    #[test]
    fn shared_reference_trait_impls_cover_regular_paths() {
        let collector = SharedCollector::new(SharedCollectorOptions {
            stats_prefix: "ref.".to_string(),
            ..Default::default()
        });
        let collector_ref = &collector;

        collector_ref.count(
            RylvStr::from_static("requests"),
            &mut [RylvTag::from_static("b:2"), RylvTag::from_static("a:1")],
        );
        collector_ref.count_add(
            RylvStr::from_static("requests"),
            4,
            &mut [RylvTag::from_static("a:1"), RylvTag::from_static("b:2")],
        );
        collector_ref.gauge_avg(
            RylvStr::from_static("load"),
            10,
            &mut [RylvTag::from_static("b:2"), RylvTag::from_static("a:1")],
        );
        collector_ref.gauge_avg(
            RylvStr::from_static("load"),
            20,
            &mut [RylvTag::from_static("a:1"), RylvTag::from_static("b:2")],
        );
        let _ = collector_ref.histogram(
            RylvStr::from_static("latency"),
            40,
            &mut [RylvTag::from_static("b:2"), RylvTag::from_static("a:1")],
        );
        let _ = collector_ref.histogram(
            RylvStr::from_static("latency"),
            60,
            &mut [RylvTag::from_static("a:1"), RylvTag::from_static("b:2")],
        );

        let drain =
            <&SharedCollector as DrainMetricCollectorTrait>::try_begin_drain(&collector_ref)
                .unwrap();
        assert_reference_lines(&drain_to_lines(drain));
    }

    #[test]
    fn raw_aggregator_record_helpers_cover_regular_sorted_and_prepared_paths() {
        let collector = SharedCollector::new(SharedCollectorOptions::default());
        let mut removals = Vec::new();
        let mut aggregator =
            Aggregator::with_hasher_builder(&collector.hasher_builder, collector.pool_count);

        record_all_helper_variants(&collector, &aggregator);

        let lines = frames_to_lines(drain_aggregator_frames(
            &mut aggregator,
            "agg.",
            &mut removals,
        ));
        assert!(lines.contains(&"agg.requests:2|c|#a:1,b:2\n".to_string()));
        assert!(lines.contains(&"agg.requests_sorted:3|c|#a:1,b:2\n".to_string()));
        assert!(lines.contains(&"agg.requests_prepared:9|c|#a:1,b:2\n".to_string()));
        assert!(lines.contains(&"agg.load:10|g|#a:1,b:2\n".to_string()));
        assert!(lines.contains(&"agg.load_sorted:20|g|#a:1,b:2\n".to_string()));
        assert!(lines.contains(&"agg.load_prepared:40|g|#a:1,b:2\n".to_string()));
        assert!(lines.contains(&"agg.latency.count:1|c|#a:1,b:2\n".to_string()));
        assert!(lines.contains(&"agg.latency_sorted.count:1|c|#a:1,b:2\n".to_string()));
        assert!(lines.contains(&"agg.latency_prepared.count:2|c|#a:1,b:2\n".to_string()));
    }

    #[test]
    fn drain_frames_remove_empty_entries_and_recycle_histograms() {
        let hasher = crate::DefaultMetricHasher::new();
        let resolved = resolve_histogram_configs(
            HistogramConfig::default(),
            HashMap::with_hasher(hasher.clone()),
            &hasher,
        );
        let mut removals = Vec::new();
        let mut aggregator = Aggregator::with_hasher_builder(&hasher, resolved.pool_count);
        let empty_configs = HashMap::with_hasher(hasher);

        record_count_add_in_aggregator(
            &aggregator,
            RylvStr::from_static("to_remove"),
            1,
            &mut [RylvTag::from_static("a:1")],
        );
        let remove_key = aggregator
            .count
            .iter()
            .find(|entry| entry.key().metric.as_ref() == "to_remove")
            .unwrap()
            .key()
            .remove_key();
        remove_from_map(&aggregator.count, &remove_key, |_| ());
        assert!(aggregator.count.is_empty());

        record_count_add_in_aggregator(
            &aggregator,
            RylvStr::from_static("requests"),
            1,
            &mut [RylvTag::from_static("a:1")],
        );
        aggregator
            .count
            .iter()
            .find(|entry| entry.key().metric.as_ref() == "requests")
            .unwrap()
            .value()
            .store(0, Ordering::SeqCst);

        record_gauge_in_aggregator(
            &aggregator,
            RylvStr::from_static("load"),
            10,
            &mut [RylvTag::from_static("a:1")],
        );
        let gauge = aggregator.gauge.iter().next().unwrap();
        gauge.take_sum();
        gauge.count.store(0, Ordering::SeqCst);
        drop(gauge);

        let _ = record_histogram_in_aggregator(
            &aggregator,
            &empty_configs,
            &resolved.default_histogram_config,
            RylvStr::from_static("latency"),
            10,
            &mut [RylvTag::from_static("a:1")],
        );
        aggregator
            .histograms
            .iter_mut()
            .find(|entry| entry.key().metric.as_ref() == "latency")
            .unwrap()
            .value_mut()
            .reset();

        let mut frames = drain_aggregator_frames(&mut aggregator, "", &mut removals);
        assert!(frames.next_frame().is_none());
        drop(frames);
        super::cleanup_drained_aggregator(&aggregator, &mut removals);

        assert!(aggregator.count.is_empty());
        assert!(aggregator.gauge.is_empty());
        assert!(aggregator.histograms.is_empty());
        assert!(
            aggregator.pool_histograms[resolved.default_histogram_config.pool_id()]
                .pop()
                .is_some()
        );
    }

    #[test]
    fn gauge_last_emits_last_value_not_average() {
        let collector = SharedCollector::new(SharedCollectorOptions {
            stats_prefix: "app.".to_string(),
            ..Default::default()
        });

        collector.gauge(
            RylvStr::from_static("connections"),
            100,
            &mut [RylvTag::from_static("pool:main")],
        );
        collector.gauge(
            RylvStr::from_static("connections"),
            200,
            &mut [RylvTag::from_static("pool:main")],
        );
        collector.gauge(
            RylvStr::from_static("connections"),
            50,
            &mut [RylvTag::from_static("pool:main")],
        );

        let lines = drain_metrics_now(&collector);
        assert_eq!(lines, vec!["app.connections:50|g|#pool:main\n".to_string()]);
        assert_eq!(drain_metrics_now(&collector), Vec::<String>::new());
    }

    #[test]
    fn gauge_last_without_tags() {
        let collector = SharedCollector::new(SharedCollectorOptions::default());

        collector.gauge(RylvStr::from_static("cpu.usage"), 73, &mut []);

        let lines = drain_metrics_now(&collector);
        assert_eq!(lines, vec!["cpu.usage:73|g\n".to_string()]);
    }

    #[test]
    fn gauge_last_emits_i64_max() {
        let collector = SharedCollector::new(SharedCollectorOptions::default());

        collector.gauge(RylvStr::from_static("max.gauge"), i64::MAX, &mut []);

        assert_eq!(
            drain_metrics_now(&collector),
            vec![format!("max.gauge:{}|g\n", i64::MAX)],
        );
    }

    #[test]
    fn gauge_last_sorted_and_prepared() {
        let collector = SharedCollector::new(SharedCollectorOptions {
            stats_prefix: "s.".to_string(),
            ..Default::default()
        });

        let sorted = collector
            .prepare_sorted_tags([RylvTag::from_static("b:2"), RylvTag::from_static("a:1")]);
        let prepared =
            collector.prepare_metric(RylvStr::from_static("temperature"), sorted.clone());

        collector.gauge_sorted(RylvStr::from_static("temperature"), 10, &sorted);
        collector.gauge_sorted(RylvStr::from_static("temperature"), 30, &sorted);
        collector.gauge_prepared(&prepared, 20);

        let lines = drain_metrics_now(&collector);
        assert_eq!(lines, vec!["s.temperature:20|g|#a:1,b:2\n".to_string()]);
    }

    #[test]
    fn gauge_last_and_gauge_avg_are_independent() {
        let collector = SharedCollector::new(SharedCollectorOptions::default());

        collector.gauge_avg(
            RylvStr::from_static("load"),
            10,
            &mut [RylvTag::from_static("a:1")],
        );
        collector.gauge_avg(
            RylvStr::from_static("load"),
            20,
            &mut [RylvTag::from_static("a:1")],
        );
        collector.gauge(
            RylvStr::from_static("load"),
            10,
            &mut [RylvTag::from_static("a:1")],
        );
        collector.gauge(
            RylvStr::from_static("load"),
            20,
            &mut [RylvTag::from_static("a:1")],
        );

        let lines = drain_metrics_now(&collector);
        // gauge_avg emits 15 (average of 10 and 20), gauge emits 20 (last value)
        // Both are gauge type (|g) but stored independently
        assert_eq!(lines.len(), 2);
        assert!(lines.contains(&"load:15|g|#a:1\n".to_string()));
        assert!(lines.contains(&"load:20|g|#a:1\n".to_string()));
    }

    #[test]
    fn gauge_last_raw_aggregator_helpers() {
        let collector = SharedCollector::new(SharedCollectorOptions::default());
        let mut removals = Vec::new();
        let mut aggregator =
            Aggregator::with_hasher_builder(&collector.hasher_builder, collector.pool_count);

        let sorted = collector
            .prepare_sorted_tags([RylvTag::from_static("b:2"), RylvTag::from_static("a:1")]);
        let prepared = collector.prepare_metric(RylvStr::from_static("gl_prepared"), sorted);

        record_gauge_last_in_aggregator(
            &aggregator,
            RylvStr::from_static("gl"),
            10,
            &mut [RylvTag::from_static("b:2"), RylvTag::from_static("a:1")],
        );
        record_gauge_last_in_aggregator(
            &aggregator,
            RylvStr::from_static("gl"),
            42,
            &mut [RylvTag::from_static("a:1"), RylvTag::from_static("b:2")],
        );
        record_gauge_last_in_aggregator_sorted(
            &aggregator,
            RylvStr::from_static("gl_sorted"),
            77,
            prepared.tags(),
        );
        record_gauge_last_in_aggregator_prepared(&aggregator, &prepared, 99);

        let lines = frames_to_lines(drain_aggregator_frames(&mut aggregator, "", &mut removals));
        assert!(lines.contains(&"gl:42|g|#a:1,b:2\n".to_string()));
        assert!(lines.contains(&"gl_sorted:77|g|#a:1,b:2\n".to_string()));
        assert!(lines.contains(&"gl_prepared:99|g|#a:1,b:2\n".to_string()));
    }

    #[test]
    fn drain_frames_remove_empty_gauge_last_entries() {
        let hasher = crate::DefaultMetricHasher::new();
        let mut removals = Vec::new();
        let mut aggregator = Aggregator::with_hasher_builder(&hasher, 0);

        record_gauge_last_in_aggregator(
            &aggregator,
            RylvStr::from_static("gl"),
            10,
            &mut [RylvTag::from_static("a:1")],
        );
        // Clear the pending value to simulate "no writes this cycle".
        let _ = aggregator.gauge_last.iter().next().unwrap().value().take();

        let mut frames = drain_aggregator_frames(&mut aggregator, "", &mut removals);
        assert!(frames.next_frame().is_none());
        drop(frames);
        super::cleanup_drained_aggregator(&aggregator, &mut removals);

        assert!(aggregator.gauge_last.is_empty());
    }

    #[test]
    fn timing_aggregates_emit_gauges() {
        let collector = SharedCollector::new(SharedCollectorOptions {
            stats_prefix: "app.".to_string(),
            ..Default::default()
        });

        let _ = collector.timing(
            RylvStr::from_static("request.duration"),
            100,
            &mut [RylvTag::from_static("endpoint:api")],
        );
        let _ = collector.timing(
            RylvStr::from_static("request.duration"),
            200,
            &mut [RylvTag::from_static("endpoint:api")],
        );

        let lines = drain_metrics_now(&collector);
        assert!(lines.contains(&"app.request.duration.count:2|c|#endpoint:api\n".to_string()));
        assert!(lines.contains(&"app.request.duration.min:100|g|#endpoint:api\n".to_string()));
        assert!(lines.contains(&"app.request.duration.max:200|g|#endpoint:api\n".to_string()));
        assert!(
            lines.contains(&"app.request.duration.95percentile:200|g|#endpoint:api\n".to_string())
        );
        assert!(
            lines.contains(&"app.request.duration.99percentile:200|g|#endpoint:api\n".to_string())
        );
        assert!(lines.contains(&"app.request.duration.avg:150|g|#endpoint:api\n".to_string()));
    }

    #[test]
    fn histogram_and_timing_values_stay_within_observed_extremes() {
        let histogram_config = HistogramConfig::default()
            .with_bounds(1, 2_000_000)
            .unwrap();
        let collector = SharedCollector::new(SharedCollectorOptions {
            default_histogram_config: histogram_config,
            ..Default::default()
        });

        collector
            .histogram(RylvStr::from_static("wide.histogram"), 1_000_001, &mut [])
            .unwrap();
        collector
            .timing(RylvStr::from_static("wide.timing"), 1_000_001, &mut [])
            .unwrap();

        let lines = drain_metrics_now(&collector);
        for metric in ["wide.histogram", "wide.timing"] {
            for suffix in ["avg", "95percentile", "99percentile", "max"] {
                assert!(
                    lines.contains(&format!("{metric}.{suffix}:1000001|g\n")),
                    "missing exact {suffix} for {metric}: {lines:?}"
                );
            }
        }
    }

    #[test]
    fn timing_without_tags() {
        let collector = SharedCollector::new(SharedCollectorOptions::default());

        let _ = collector.timing(RylvStr::from_static("db.query"), 42, &mut []);

        let lines = drain_metrics_now(&collector);
        assert!(lines.contains(&"db.query.count:1|c\n".to_string()));
        assert!(lines.contains(&"db.query.min:42|g\n".to_string()));
        assert!(lines.contains(&"db.query.max:42|g\n".to_string()));
    }

    #[test]
    fn timing_sorted_and_prepared() {
        let collector = SharedCollector::new(SharedCollectorOptions {
            stats_prefix: "s.".to_string(),
            ..Default::default()
        });

        let sorted = collector
            .prepare_sorted_tags([RylvTag::from_static("b:2"), RylvTag::from_static("a:1")]);
        let prepared = collector.prepare_metric(RylvStr::from_static("duration"), sorted.clone());

        let _ = collector.timing_sorted(RylvStr::from_static("duration"), 40, &sorted);
        let _ = collector.timing_prepared(&prepared, 60);

        let lines = drain_metrics_now(&collector);
        assert!(lines.contains(&"s.duration.count:2|c|#a:1,b:2\n".to_string()));
        assert!(lines.contains(&"s.duration.min:40|g|#a:1,b:2\n".to_string()));
        assert!(lines.contains(&"s.duration.max:60|g|#a:1,b:2\n".to_string()));
    }

    #[test]
    fn timing_and_histogram_are_independent() {
        let collector = SharedCollector::new(SharedCollectorOptions::default());

        let _ = collector.histogram(
            RylvStr::from_static("latency"),
            100,
            &mut [RylvTag::from_static("a:1")],
        );
        let _ = collector.timing(
            RylvStr::from_static("latency"),
            200,
            &mut [RylvTag::from_static("a:1")],
        );

        let lines = drain_metrics_now(&collector);
        // Both aggregations emit gauges, but their series remain independent.
        assert!(lines.contains(&"latency.min:100|g|#a:1\n".to_string()));
        assert!(lines.contains(&"latency.min:200|g|#a:1\n".to_string()));
    }

    #[test]
    fn shared_reference_timing_trait_impls_cover_regular_paths() {
        let collector = SharedCollector::new(SharedCollectorOptions {
            stats_prefix: "ref.".to_string(),
            ..Default::default()
        });
        let collector_ref = &collector;

        let _ = collector_ref.timing(
            RylvStr::from_static("duration"),
            40,
            &mut [RylvTag::from_static("b:2"), RylvTag::from_static("a:1")],
        );
        let _ = collector_ref.timing(
            RylvStr::from_static("duration"),
            60,
            &mut [RylvTag::from_static("a:1"), RylvTag::from_static("b:2")],
        );

        let drain =
            <&SharedCollector as DrainMetricCollectorTrait>::try_begin_drain(&collector_ref)
                .unwrap();
        assert_timing_reference_lines(&drain_to_lines(drain));
    }

    #[test]
    fn raw_aggregator_timing_helpers_cover_regular_sorted_and_prepared_paths() {
        let collector = SharedCollector::new(SharedCollectorOptions::default());
        let mut removals = Vec::new();
        let mut aggregator =
            Aggregator::with_hasher_builder(&collector.hasher_builder, collector.pool_count);

        let sorted = collector
            .prepare_sorted_tags([RylvTag::from_static("b:2"), RylvTag::from_static("a:1")]);
        let prepared_a =
            collector.prepare_metric(RylvStr::from_static("timing_prepared"), sorted.clone());
        let prepared_b = collector.prepare_metric(RylvStr::from_static("timing_prepared"), sorted);

        let _ = record_timing_in_aggregator(
            &aggregator,
            &collector.histogram_configs,
            &collector.default_histogram_config,
            RylvStr::from_static("timing"),
            40,
            &mut [RylvTag::from_static("b:2"), RylvTag::from_static("a:1")],
        );
        let _ = record_timing_in_aggregator_sorted(
            &aggregator,
            &collector.histogram_configs,
            &collector.default_histogram_config,
            RylvStr::from_static("timing_sorted"),
            50,
            prepared_a.tags(),
        );
        let _ = record_timing_in_aggregator_prepared(
            &aggregator,
            &collector.histogram_configs,
            &collector.default_histogram_config,
            &prepared_a,
            60,
        );
        let _ = record_timing_in_aggregator_prepared(
            &aggregator,
            &collector.histogram_configs,
            &collector.default_histogram_config,
            &prepared_b,
            70,
        );

        let lines = frames_to_lines(drain_aggregator_frames(
            &mut aggregator,
            "agg.",
            &mut removals,
        ));
        assert!(lines.contains(&"agg.timing.count:1|c|#a:1,b:2\n".to_string()));
        assert!(lines.contains(&"agg.timing_sorted.count:1|c|#a:1,b:2\n".to_string()));
        assert!(lines.contains(&"agg.timing_prepared.count:2|c|#a:1,b:2\n".to_string()));
        // Verify timing aggregates are serialized as gauges.
        assert!(lines.contains(&"agg.timing.min:40|g|#a:1,b:2\n".to_string()));
        assert!(lines.contains(&"agg.timing_sorted.min:50|g|#a:1,b:2\n".to_string()));
    }

    #[test]
    fn drain_frames_remove_empty_timing_entries_and_recycle_pool() {
        let hasher = crate::DefaultMetricHasher::new();
        let resolved = resolve_histogram_configs(
            HistogramConfig::default(),
            HashMap::with_hasher(hasher.clone()),
            &hasher,
        );
        let mut removals = Vec::new();
        let mut aggregator = Aggregator::with_hasher_builder(&hasher, resolved.pool_count);
        let empty_configs = HashMap::with_hasher(hasher);

        let _ = record_timing_in_aggregator(
            &aggregator,
            &empty_configs,
            &resolved.default_histogram_config,
            RylvStr::from_static("duration"),
            10,
            &mut [RylvTag::from_static("a:1")],
        );
        // Reset the histogram to simulate empty timing entry
        aggregator
            .timings
            .iter_mut()
            .find(|entry| entry.key().metric.as_ref() == "duration")
            .unwrap()
            .value_mut()
            .reset();

        let mut frames = drain_aggregator_frames(&mut aggregator, "", &mut removals);
        assert!(frames.next_frame().is_none());
        drop(frames);
        super::cleanup_drained_aggregator(&aggregator, &mut removals);

        assert!(aggregator.timings.is_empty());
        assert!(
            aggregator.pool_histograms[resolved.default_histogram_config.pool_id()]
                .pop()
                .is_some()
        );
    }

    #[test]
    fn timing_collector_drains_sorted_and_prepared_metrics() {
        let collector = SharedCollector::new(SharedCollectorOptions {
            stats_prefix: "sans.".to_string(),
            ..Default::default()
        });

        let sorted = collector
            .prepare_sorted_tags([RylvTag::from_static("b:2"), RylvTag::from_static("a:1")]);
        let prepared = collector.prepare_metric(RylvStr::from_static("duration"), sorted.clone());

        let _ = collector.timing_sorted(RylvStr::from_static("duration"), 40, &sorted);
        let _ = collector.timing_prepared(&prepared, 60);

        let lines = drain_metrics_now(&collector);
        assert_eq!(
            lines,
            vec![
                "sans.duration.95percentile:60|g|#a:1,b:2\n".to_string(),
                "sans.duration.99percentile:60|g|#a:1,b:2\n".to_string(),
                "sans.duration.avg:50|g|#a:1,b:2\n".to_string(),
                "sans.duration.count:2|c|#a:1,b:2\n".to_string(),
                "sans.duration.max:60|g|#a:1,b:2\n".to_string(),
                "sans.duration.min:40|g|#a:1,b:2\n".to_string(),
            ]
        );
        assert_eq!(drain_metrics_now(&collector), Vec::<String>::new());
    }

    #[test]
    fn histogram_and_timing_share_pool_and_recycle_wrappers() {
        let hasher = crate::DefaultMetricHasher::new();
        let resolved = resolve_histogram_configs(
            HistogramConfig::default(),
            HashMap::with_hasher(hasher.clone()),
            &hasher,
        );
        let mut removals = Vec::new();
        let mut aggregator = Aggregator::with_hasher_builder(&hasher, resolved.pool_count);
        let empty_configs = HashMap::with_hasher(hasher);
        let pool_id = resolved.default_histogram_config.pool_id();

        // Record a histogram and reset it so the drain recycles the wrapper.
        let _ = record_histogram_in_aggregator(
            &aggregator,
            &empty_configs,
            &resolved.default_histogram_config,
            RylvStr::from_static("latency"),
            10,
            &mut [RylvTag::from_static("a:1")],
        );
        aggregator
            .histograms
            .iter_mut()
            .next()
            .unwrap()
            .value_mut()
            .reset();

        let mut frames = drain_aggregator_frames(&mut aggregator, "", &mut removals);
        assert!(frames.next_frame().is_none());
        drop(frames);
        super::cleanup_drained_aggregator(&aggregator, &mut removals);

        // One wrapper recycled from histogram drain into shared pool.
        assert_eq!(aggregator.pool_histograms[pool_id].len(), 1);

        // Now record a timing — it should reuse the recycled wrapper from the shared pool.
        let _ = record_timing_in_aggregator(
            &aggregator,
            &empty_configs,
            &resolved.default_histogram_config,
            RylvStr::from_static("duration"),
            20,
            &mut [RylvTag::from_static("a:1")],
        );

        // Pool should be empty because the timing consumed the recycled wrapper.
        assert_eq!(aggregator.pool_histograms[pool_id].len(), 0);

        // Drain the timing and verify it emits as a gauge.
        let lines = frames_to_lines(drain_aggregator_frames(&mut aggregator, "", &mut removals));
        assert!(lines
            .iter()
            .any(|l| l.contains("duration") && l.contains("|g")));
    }

    #[test]
    fn default_count_sorted_delegates_to_count_add_sorted() {
        let collector = SharedCollector::new(SharedCollectorOptions {
            stats_prefix: "ds.".to_string(),
            ..Default::default()
        });
        let sorted = collector.prepare_sorted_tags([RylvTag::from_static("a:1")]);
        collector.count_sorted(RylvStr::from_static("hits"), &sorted);
        collector.count_sorted(RylvStr::from_static("hits"), &sorted);

        let lines = drain_metrics_now(&collector);
        assert_eq!(lines, vec!["ds.hits:2|c|#a:1\n".to_string()]);
    }

    #[test]
    fn default_count_prepared_delegates_to_count_add_prepared() {
        let collector = SharedCollector::new(SharedCollectorOptions {
            stats_prefix: "dp.".to_string(),
            ..Default::default()
        });
        let sorted = collector.prepare_sorted_tags([RylvTag::from_static("a:1")]);
        let prepared = collector.prepare_metric(RylvStr::from_static("hits"), sorted);
        collector.count_prepared(&prepared);
        collector.count_prepared(&prepared);
        collector.count_prepared(&prepared);

        let lines = drain_metrics_now(&collector);
        assert_eq!(lines, vec!["dp.hits:3|c|#a:1\n".to_string()]);
    }

    #[test]
    fn gauge_sorted_and_prepared_last_write_wins() {
        let collector = SharedCollector::new(SharedCollectorOptions {
            stats_prefix: "g.".to_string(),
            ..Default::default()
        });
        let sorted = collector.prepare_sorted_tags([RylvTag::from_static("a:1")]);
        let prepared = collector.prepare_metric(RylvStr::from_static("load_p"), sorted.clone());

        collector.gauge_sorted(RylvStr::from_static("load_s"), 10, &sorted);
        collector.gauge_sorted(RylvStr::from_static("load_s"), 20, &sorted);
        collector.gauge_prepared(&prepared, 30);
        collector.gauge_prepared(&prepared, 40);

        let lines = drain_metrics_now(&collector);
        assert!(lines.contains(&"g.load_s:20|g|#a:1\n".to_string()));
        assert!(lines.contains(&"g.load_p:40|g|#a:1\n".to_string()));
    }

    #[test]
    fn timing_sorted_and_prepared_default_methods() {
        let collector = SharedCollector::new(SharedCollectorOptions {
            stats_prefix: "t.".to_string(),
            ..Default::default()
        });
        let sorted = collector.prepare_sorted_tags([RylvTag::from_static("a:1")]);
        let prepared = collector.prepare_metric(RylvStr::from_static("dur_p"), sorted.clone());

        let _ = collector.timing_sorted(RylvStr::from_static("dur_s"), 100, &sorted);
        let _ = collector.timing_prepared(&prepared, 200);

        let lines = drain_metrics_now(&collector);
        assert!(lines
            .iter()
            .any(|l| l.contains("dur_s") && l.contains("|g")));
        assert!(lines
            .iter()
            .any(|l| l.contains("dur_p") && l.contains("|g")));
    }

    #[test]
    fn compound_tags_through_collector() {
        let collector = SharedCollector::new(SharedCollectorOptions::default());

        collector.count(
            RylvStr::from_static("requests"),
            &mut [
                RylvTag::Compound(RylvStr::from_static("env"), RylvStr::from_static("prod")),
                RylvTag::from_static("az:use1"),
            ],
        );

        let lines = drain_metrics_now(&collector);
        assert_eq!(lines, vec!["requests:1|c|#az:use1,env:prod\n".to_string()]);
    }

    #[test]
    fn shared_ref_covers_all_sorted_prepared_and_unsorted_paths() {
        let collector = SharedCollector::new(SharedCollectorOptions {
            stats_prefix: "rp.".to_string(),
            ..Default::default()
        });

        MetricCollectorTrait::count(
            &collector,
            RylvStr::from_static("cnt"),
            &mut [RylvTag::from_static("a:1")],
        );
        MetricCollectorTrait::count_add(
            &collector,
            RylvStr::from_static("cnt"),
            4,
            &mut [RylvTag::from_static("a:1")],
        );
        MetricCollectorTrait::gauge_avg(
            &collector,
            RylvStr::from_static("gavg"),
            10,
            &mut [RylvTag::from_static("a:1")],
        );
        MetricCollectorTrait::gauge(
            &collector,
            RylvStr::from_static("lww"),
            20,
            &mut [RylvTag::from_static("a:1")],
        );
        let _ = MetricCollectorTrait::timing(
            &collector,
            RylvStr::from_static("dur"),
            100,
            &mut [RylvTag::from_static("a:1")],
        );
        let _ = MetricCollectorTrait::histogram(
            &collector,
            RylvStr::from_static("lat"),
            50,
            &mut [RylvTag::from_static("a:1")],
        );

        // sorted via reference UFCS
        let sorted =
            MetricCollectorTrait::prepare_sorted_tags(&collector, [RylvTag::from_static("a:1")]);

        let _ = MetricCollectorTrait::histogram_sorted(
            &collector,
            RylvStr::from_static("lat_s"),
            50,
            &sorted,
        );
        MetricCollectorTrait::count_add_sorted(
            &collector,
            RylvStr::from_static("cnt_s"),
            2,
            &sorted,
        );
        MetricCollectorTrait::gauge_avg_sorted(
            &collector,
            RylvStr::from_static("gavg_s"),
            30,
            &sorted,
        );
        MetricCollectorTrait::gauge_sorted(&collector, RylvStr::from_static("glww_s"), 40, &sorted);
        let _ = MetricCollectorTrait::timing_sorted(
            &collector,
            RylvStr::from_static("dur_s"),
            60,
            &sorted,
        );

        // prepared via reference UFCS
        let prepared_h = MetricCollectorTrait::prepare_metric(
            &collector,
            RylvStr::from_static("lat_p"),
            sorted.clone(),
        );
        let prepared_c =
            MetricCollectorTrait::prepare_metric(&collector, RylvStr::from_static("cnt_p"), sorted);

        let _ = MetricCollectorTrait::histogram_prepared(&collector, &prepared_h, 70);
        MetricCollectorTrait::count_add_prepared(&collector, &prepared_c, 3);
        MetricCollectorTrait::gauge_avg_prepared(&collector, &prepared_h, 80);
        MetricCollectorTrait::gauge_prepared(&collector, &prepared_h, 90);
        let _ = MetricCollectorTrait::timing_prepared(&collector, &prepared_h, 110);

        let lines = drain_metrics_now(&collector);
        assert!(lines.iter().any(|l| l.contains("cnt")));
        assert!(lines.iter().any(|l| l.contains("lww") && l.contains("|g")));
        assert!(lines.iter().any(|l| l.contains("dur") && l.contains("|g")));
        assert!(lines.iter().any(|l| l.contains("lat_s")));
        assert!(lines.iter().any(|l| l.contains("cnt_s")));
        assert!(lines.iter().any(|l| l.contains("gavg_s")));
        assert!(lines.iter().any(|l| l.contains("glww_s")));
        assert!(lines.iter().any(|l| l.contains("dur_s")));
        assert!(lines.iter().any(|l| l.contains("lat_p")));
        assert!(lines.iter().any(|l| l.contains("cnt_p")));
    }
}
