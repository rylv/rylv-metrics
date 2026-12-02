use crate::dogstats::collector::{MetricFrameRef, MetricKind, MetricSuffix, MetricValue};
use crate::dogstats::histogram_config::{
    resolve_histogram_configs, Bounds, HistogramBaseMetric, HistogramBaseMetrics, HistogramConfig,
    HistogramPoolSpec, ResolvedHistogramConfig, ResolvedHistogramConfigs,
};
use crate::dogstats::sorted_tags::{combine_metric_tags_hash, hash_tags, PreparedMetric};
use crate::dogstats::{
    aggregator::{
        to_agg_entry_key, AggregatorEntryKey, HistogramWrapper, LookupKey, LookupKeySorted,
        RemoveKey,
    },
    RylvStr, RylvTag, RylvTags, SortedTags,
};
use crate::error::histogram_record_error;
use crate::{DefaultMetricHasher, MetricResult};
use std::cmp::{max, min};
use std::collections::HashMap;
use std::hash::BuildHasher;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use super::{DrainMetricCollectorTrait, MetricCollectorTrait, MetricDrain};
use crossbeam::utils::CachePadded;
use hashbrown::hash_table::Entry::{Occupied, Vacant};
use hashbrown::HashTable;
use hdrhistogram::{Histogram, RecordError};
use parking_lot::Mutex;
use thread_local::ThreadLocal;
use tracing::error;

const MAX_RECYCLED_GLOBAL_HISTOGRAMS_PER_POOL: Option<usize> = Some(100);
const MAX_RECYCLED_LOCAL_HISTOGRAMS_PER_POOL: usize = 100;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct GaugeLastState {
    sequence: u64,
    value: i64,
}

#[derive(Clone, Copy, Default)]
struct GaugeStateHb {
    /// Wider than the sampled `i64` values so the accumulated sum cannot
    /// overflow for any realistic number of samples (the mean of two
    /// `i64::MAX` samples must be exact).
    sum: i128,
    count: u64,
}

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
enum DrainStage {
    Count,
    Gauge,
    GaugeLast,
    Histogram,
    Timing,
    Done,
}

struct LocalAggregatorHb<S>
where
    S: BuildHasher + Clone,
{
    histograms: HashTable<(AggregatorEntryKey<S>, HistogramWrapper)>,
    timings: HashTable<(AggregatorEntryKey<S>, HistogramWrapper)>,
    count: HashTable<(AggregatorEntryKey<S>, i64)>,
    gauge: HashTable<(AggregatorEntryKey<S>, GaugeStateHb)>,
    gauge_last: HashTable<(AggregatorEntryKey<S>, Option<GaugeLastState>)>,
    pool_histograms: Vec<Vec<HistogramWrapper>>,
}

struct AggregatorSplitBorrow<'a, S: BuildHasher + Clone> {
    histograms: &'a mut HashTable<(AggregatorEntryKey<S>, HistogramWrapper)>,
    pool_histograms: &'a mut [Vec<HistogramWrapper>],
}

struct TimingSplitBorrow<'a, S: BuildHasher + Clone> {
    timings: &'a mut HashTable<(AggregatorEntryKey<S>, HistogramWrapper)>,
    pool_histograms: &'a mut [Vec<HistogramWrapper>],
}

impl<S> LocalAggregatorHb<S>
where
    S: BuildHasher + Clone,
{
    fn with_pool_count(hasher_builder: &S, pool_count: usize) -> Self {
        let _ = hasher_builder;
        Self {
            histograms: HashTable::new(),
            timings: HashTable::new(),
            count: HashTable::new(),
            gauge: HashTable::new(),
            gauge_last: HashTable::new(),
            pool_histograms: (0..pool_count).map(|_| Vec::new()).collect(),
        }
    }

    fn empty_like(&self) -> Self {
        Self {
            histograms: HashTable::with_capacity(self.histograms.len()),
            timings: HashTable::with_capacity(self.timings.len()),
            count: HashTable::with_capacity(self.count.len()),
            gauge: HashTable::with_capacity(self.gauge.len()),
            gauge_last: HashTable::with_capacity(self.gauge_last.len()),
            pool_histograms: self
                .pool_histograms
                .iter()
                .map(|pool| Vec::with_capacity(pool.len()))
                .collect(),
        }
    }

    fn split_borrow(&mut self) -> AggregatorSplitBorrow<'_, S> {
        AggregatorSplitBorrow {
            histograms: &mut self.histograms,
            pool_histograms: &mut self.pool_histograms,
        }
    }

    fn split_borrow_timings(&mut self) -> TimingSplitBorrow<'_, S> {
        TimingSplitBorrow {
            timings: &mut self.timings,
            pool_histograms: &mut self.pool_histograms,
        }
    }

    const fn swap_with(&mut self, fresh: Self) -> Self {
        std::mem::replace(self, fresh)
    }
}

fn get_histogram_from_pool(
    pool_histograms: &mut [Vec<HistogramWrapper>],
    pool_id: usize,
    sig_fig: crate::dogstats::aggregator::SigFig,
    bounds: Bounds,
    percentiles: Arc<[f64]>,
    emit_base_metrics: HistogramBaseMetrics,
) -> Option<HistogramWrapper> {
    if let Some(mut histogram) = pool_histograms[pool_id].pop() {
        histogram.percentiles = percentiles;
        histogram.emit_base_metrics = emit_base_metrics;
        return Some(histogram);
    }

    new_histogram_wrapper(pool_id, sig_fig, bounds, percentiles, emit_base_metrics)
}

fn pop_histogram_from_pool(
    pool_histograms: &mut [Vec<HistogramWrapper>],
    pool_id: usize,
    percentiles: Arc<[f64]>,
    emit_base_metrics: HistogramBaseMetrics,
) -> Option<HistogramWrapper> {
    let mut histogram = pool_histograms[pool_id].pop()?;
    histogram.percentiles = percentiles;
    histogram.emit_base_metrics = emit_base_metrics;
    Some(histogram)
}

fn new_histogram_wrapper(
    pool_id: usize,
    sig_fig: crate::dogstats::aggregator::SigFig,
    bounds: Bounds,
    percentiles: Arc<[f64]>,
    emit_base_metrics: HistogramBaseMetrics,
) -> Option<HistogramWrapper> {
    if let Ok(histogram) = Histogram::new_with_bounds(bounds.min(), bounds.max(), sig_fig.value()) {
        return Some(HistogramWrapper {
            pool_id,
            histogram,
            min: u64::MAX,
            max: u64::MIN,
            sum: 0,
            percentiles,
            emit_base_metrics,
        });
    }

    None
}

fn recycle_local_histogram(
    pool_histograms: &mut [Vec<HistogramWrapper>],
    histogram: HistogramWrapper,
) {
    let pool = &mut pool_histograms[histogram.pool_id];
    if pool.len() < MAX_RECYCLED_LOCAL_HISTOGRAMS_PER_POOL {
        pool.push(histogram);
    }
}

fn get_histogram_from_pool_config(
    pool_histograms: &mut [Vec<HistogramWrapper>],
    config: &ResolvedHistogramConfig,
) -> Option<HistogramWrapper> {
    get_histogram_from_pool(
        pool_histograms,
        config.pool_id(),
        config.sig_fig(),
        config.bounds(),
        config.percentiles().clone(),
        config.emit_base_metrics(),
    )
}

fn get_fresh_histogram_for_merge(
    local_pool_histograms: &mut [Vec<HistogramWrapper>],
    global_pool_histograms: &mut [Vec<HistogramWrapper>],
    pool_specs: &[HistogramPoolSpec],
    current: &HistogramWrapper,
) -> Option<HistogramWrapper> {
    let pool_id = current.pool_id;
    let pool_spec = &pool_specs[pool_id];
    let percentiles = current.percentiles.clone();
    let emit_base_metrics = current.emit_base_metrics;

    pop_histogram_from_pool(
        global_pool_histograms,
        pool_id,
        percentiles.clone(),
        emit_base_metrics,
    )
    .or_else(|| {
        pop_histogram_from_pool(
            local_pool_histograms,
            pool_id,
            percentiles.clone(),
            emit_base_metrics,
        )
    })
    .or_else(|| {
        new_histogram_wrapper(
            pool_id,
            pool_spec.sig_fig,
            pool_spec.bounds,
            percentiles,
            emit_base_metrics,
        )
    })
}

struct GlobalAggregatorHb<S>
where
    S: BuildHasher + Clone,
{
    histograms: HashTable<(AggregatorEntryKey<S>, HistogramWrapper)>,
    timings: HashTable<(AggregatorEntryKey<S>, HistogramWrapper)>,
    count: HashTable<(AggregatorEntryKey<S>, i64)>,
    gauge: HashTable<(AggregatorEntryKey<S>, GaugeStateHb)>,
    gauge_last: HashTable<(AggregatorEntryKey<S>, Option<GaugeLastState>)>,
    pool_histograms: Vec<Vec<HistogramWrapper>>,
    key_to_remove: Vec<(DrainStage, RemoveKey)>,
}

impl<S> GlobalAggregatorHb<S>
where
    S: BuildHasher + Clone,
{
    fn with_pool_count(hasher_builder: &S, pool_count: usize) -> Self {
        let _ = hasher_builder;
        Self {
            histograms: HashTable::new(),
            timings: HashTable::new(),
            count: HashTable::new(),
            gauge: HashTable::new(),
            gauge_last: HashTable::new(),
            pool_histograms: (0..pool_count).map(|_| Vec::new()).collect(),
            key_to_remove: Vec::new(),
        }
    }

    fn empty_like(&self) -> Self {
        Self {
            histograms: HashTable::with_capacity(self.histograms.len()),
            timings: HashTable::with_capacity(self.timings.len()),
            count: HashTable::with_capacity(self.count.len()),
            gauge: HashTable::with_capacity(self.gauge.len()),
            gauge_last: HashTable::with_capacity(self.gauge_last.len()),
            pool_histograms: self
                .pool_histograms
                .iter()
                .map(|pool| Vec::with_capacity(pool.len()))
                .collect(),
            key_to_remove: Vec::with_capacity(self.key_to_remove.capacity()),
        }
    }
}

/// Thread-local collector using `Mutex<hashbrown::HashTable<..>>` for hot-path aggregation.
///
/// This type keeps one local map set per thread and merges ownership into a global
/// map set during flush, avoiding concurrent map access in the write hot path.
pub struct TLSCollector<S = DefaultMetricHasher>
where
    S: BuildHasher + Clone + Send,
{
    stats_prefix: String,
    buffers: ThreadLocal<CachePadded<Mutex<LocalAggregatorHb<S>>>>,
    hasher_builder: S,
    collector_id: u64,
    pool_count: usize,
    histogram_configs: HashMap<String, ResolvedHistogramConfig, S>,
    pool_specs: Arc<[HistogramPoolSpec]>,
    default_histogram_config: ResolvedHistogramConfig,
    global_aggregator: Mutex<GlobalAggregatorHb<S>>,
    recycled_global_aggregators: Mutex<Vec<GlobalAggregatorHb<S>>>,
    recycled_local_aggregators: Mutex<Vec<LocalAggregatorHb<S>>>,
    recycled_remove_keys: Mutex<Vec<Vec<RemoveKey>>>,
    next_gauge_sequence: AtomicU64,
}

impl<S> TLSCollector<S>
where
    S: BuildHasher + Clone + Send + Sync + 'static,
{
    /// Creates a hashbrown-based TLS collector from the provided options.
    #[cold]
    #[must_use]
    pub fn new(options: TLSCollectorOptions<S>) -> Self {
        let ResolvedHistogramConfigs {
            default_histogram_config,
            histogram_configs,
            pool_specs,
            pool_count,
        } = resolve_histogram_configs(
            options.default_histogram_config,
            options.histogram_configs,
            &options.hasher_builder,
        );
        Self {
            stats_prefix: options.stats_prefix,
            buffers: ThreadLocal::new(),
            pool_count,
            pool_specs,
            global_aggregator: Mutex::new(GlobalAggregatorHb::with_pool_count(
                &options.hasher_builder,
                pool_count,
            )),
            histogram_configs,
            default_histogram_config,
            hasher_builder: options.hasher_builder,
            collector_id: crate::dogstats::sorted_tags::next_collector_id(),
            recycled_global_aggregators: Mutex::new(Vec::new()),
            recycled_local_aggregators: Mutex::new(Vec::new()),
            recycled_remove_keys: Mutex::new(Vec::new()),
            next_gauge_sequence: AtomicU64::new(0),
        }
    }

    fn get_or_create_thread_local_aggregator(&self) -> &CachePadded<Mutex<LocalAggregatorHb<S>>> {
        self.buffers.get_or(|| {
            CachePadded::new(Mutex::new(LocalAggregatorHb::with_pool_count(
                &self.hasher_builder,
                self.pool_count,
            )))
        })
    }

    #[cold]
    fn flush_all_to_global(&self) -> GlobalAggregatorHb<S> {
        self.flush_all_to_global_with_hook(|| {})
    }

    fn flush_all_to_global_with_hook(
        &self,
        mut after_local_swap: impl FnMut(),
    ) -> GlobalAggregatorHb<S> {
        // Lock global only to swap the active generation with a fresh recycled one.
        let mut global_to_merge = {
            let mut global_guard = self.global_aggregator.lock();
            let fresh_global = self
                .recycled_global_aggregators
                .lock()
                .pop()
                .unwrap_or_else(|| global_guard.empty_like());
            std::mem::replace(&mut *global_guard, fresh_global)
        };

        // Swap each local quickly and merge into exclusive global.
        let mut to_remove = self.recycled_remove_keys.lock().pop().unwrap_or_default();
        for buffer in &self.buffers {
            let mut local_guard = buffer.lock();
            let fresh = self
                .recycled_local_aggregators
                .lock()
                .pop()
                .unwrap_or_else(|| local_guard.empty_like());
            let mut local = local_guard.swap_with(fresh);
            drop(local_guard);
            // A producer can now write to the fresh local buffer while this
            // detached buffer is still waiting to be merged.
            after_local_swap();
            merge_local_aggregator_into_global_hashbrown(
                &mut local,
                &mut global_to_merge,
                &self.pool_specs,
                &mut to_remove,
            );
            to_remove.clear();
            self.recycle(local);
        }
        self.recycled_remove_keys.lock().push(to_remove);

        global_to_merge
    }

    #[cold]
    fn recycle(&self, local: LocalAggregatorHb<S>) {
        self.recycled_local_aggregators.lock().push(local);
    }

    #[cold]
    fn recycle_global(&self, global: GlobalAggregatorHb<S>) {
        self.recycled_global_aggregators.lock().push(global);
    }

    #[cold]
    fn begin_drain(&self) -> TLSDrain<'_, S> {
        let global = self.flush_all_to_global();
        TLSDrain::new(self, global)
    }

    #[inline]
    fn record_histogram(
        &self,
        metric: RylvStr<'_>,
        value: u64,
        tags: &mut [RylvTag<'_>],
    ) -> Result<(), RecordError> {
        if tags.len() > 1 {
            tags.sort_unstable();
        }
        self.record_histogram_presorted(metric, value, tags)
    }

    #[inline]
    fn record_histogram_presorted(
        &self,
        metric: RylvStr<'_>,
        value: u64,
        tags: &[RylvTag<'_>],
    ) -> Result<(), RecordError> {
        debug_assert!(tags.is_sorted());
        let lookup = build_lookup_key(metric, tags, &self.hasher_builder);
        let buffer = self.get_or_create_thread_local_aggregator();

        let mut aggregator = buffer.lock();
        let split = aggregator.split_borrow();
        let result = match split.histograms.entry(
            lookup.hash,
            |(key, _)| lookup.compare(key),
            |(key, _)| key.hash,
        ) {
            Occupied(mut entry) => entry.get_mut().1.record(value),
            Vacant(entry) => {
                let histogram_config = self
                    .histogram_configs
                    .get(lookup.metric.as_ref())
                    .unwrap_or(&self.default_histogram_config);
                get_histogram_from_pool_config(split.pool_histograms, histogram_config).map_or(
                    Ok(()),
                    |mut histogram| {
                        let result = histogram.record(value);
                        if result.is_ok() {
                            entry.insert((lookup.into_key(), histogram));
                        } else {
                            // The value was rejected: the wrapper stays
                            // empty, so it is recycled instead of being
                            // inserted into the table.
                            recycle_local_histogram(split.pool_histograms, histogram);
                        }
                        result
                    },
                )
            }
        };
        drop(aggregator);
        result
    }

    fn record_histogram_sorted(
        &self,
        metric: RylvStr<'_>,
        value: u64,
        tags: &SortedTags<S>,
    ) -> Result<(), RecordError> {
        let hash =
            combine_metric_tags_hash(&self.hasher_builder, metric.as_ref(), tags.tags_hash());
        let lookup = LookupKeySorted {
            metric,
            sorted_tags: tags,
            hash,
        };

        let buffer = self.get_or_create_thread_local_aggregator();

        {
            let mut aggregator = buffer.lock();
            let split = aggregator.split_borrow();
            let result =
                match split.histograms.entry(
                    lookup.hash,
                    |(key, _)| lookup.compare(key),
                    |(key, _)| key.hash,
                ) {
                    Occupied(mut entry) => entry.get_mut().1.record(value),
                    Vacant(entry) => {
                        let histogram_config = self
                            .histogram_configs
                            .get(lookup.metric.as_ref())
                            .unwrap_or(&self.default_histogram_config);
                        get_histogram_from_pool_config(split.pool_histograms, histogram_config)
                            .map_or(Ok(()), |mut histogram| {
                                let result = histogram.record(value);
                                if result.is_ok() {
                                    entry.insert((lookup.into_key(), histogram));
                                } else {
                                    // The value was rejected: the wrapper stays
                                    // empty, so it is recycled instead of being
                                    // inserted into the table.
                                    recycle_local_histogram(split.pool_histograms, histogram);
                                }
                                result
                            })
                    }
                };
            drop(aggregator);
            result
        }
    }

    fn record_histogram_prepared(
        &self,
        prepared: &PreparedMetric<S>,
        value: u64,
    ) -> Result<(), RecordError> {
        let buffer = self.get_or_create_thread_local_aggregator();
        let mut aggregator = buffer.lock();
        let split = aggregator.split_borrow();
        let entry_id = prepared.prepared_id();
        if let Some((_, histogram)) = split
            .histograms
            .find_mut(prepared.hash(), |(key, _)| key.id == entry_id)
        {
            return histogram.record(value);
        }

        let result = match split.histograms.entry(
            prepared.hash(),
            |(key, _)| match_prepared_agg_key(key, prepared),
            |(key, _)| key.hash,
        ) {
            Occupied(mut entry) => entry.get_mut().1.record(value),
            Vacant(entry) => {
                let histogram_config = self
                    .histogram_configs
                    .get(prepared.metric().as_ref())
                    .unwrap_or(&self.default_histogram_config);

                get_histogram_from_pool_config(split.pool_histograms, histogram_config).map_or(
                    Ok(()),
                    |mut histogram| {
                        let result = histogram.record(value);
                        if result.is_ok() {
                            entry.insert((to_agg_entry_key(prepared), histogram));
                        } else {
                            // The value was rejected: the wrapper stays empty,
                            // so it is recycled instead of being inserted into
                            // the table.
                            recycle_local_histogram(split.pool_histograms, histogram);
                        }
                        result
                    },
                )
            }
        };
        drop(aggregator);
        result
    }

    fn record_timing(
        &self,
        metric: RylvStr<'_>,
        value: u64,
        tags: &mut [RylvTag<'_>],
    ) -> Result<(), RecordError> {
        if tags.len() > 1 {
            tags.sort_unstable();
        }
        self.record_timing_presorted(metric, value, tags)
    }

    #[inline]
    fn record_timing_presorted(
        &self,
        metric: RylvStr<'_>,
        value: u64,
        tags: &[RylvTag<'_>],
    ) -> Result<(), RecordError> {
        debug_assert!(tags.is_sorted());
        let lookup = build_lookup_key(metric, tags, &self.hasher_builder);
        let buffer = self.get_or_create_thread_local_aggregator();

        {
            let mut aggregator = buffer.lock();
            let split = aggregator.split_borrow_timings();
            let result =
                match split.timings.entry(
                    lookup.hash,
                    |(key, _)| lookup.compare(key),
                    |(key, _)| key.hash,
                ) {
                    Occupied(mut entry) => entry.get_mut().1.record(value),
                    Vacant(entry) => {
                        let histogram_config = self
                            .histogram_configs
                            .get(lookup.metric.as_ref())
                            .unwrap_or(&self.default_histogram_config);
                        get_histogram_from_pool_config(split.pool_histograms, histogram_config)
                            .map_or(Ok(()), |mut histogram| {
                                let result = histogram.record(value);
                                if result.is_ok() {
                                    entry.insert((lookup.into_key(), histogram));
                                } else {
                                    // The value was rejected: the wrapper stays
                                    // empty, so it is recycled instead of being
                                    // inserted into the table.
                                    recycle_local_histogram(split.pool_histograms, histogram);
                                }
                                result
                            })
                    }
                };
            drop(aggregator);
            result
        }
    }

    fn record_timing_sorted(
        &self,
        metric: RylvStr<'_>,
        value: u64,
        tags: &SortedTags<S>,
    ) -> Result<(), RecordError> {
        let hash =
            combine_metric_tags_hash(&self.hasher_builder, metric.as_ref(), tags.tags_hash());
        let lookup = LookupKeySorted {
            metric,
            sorted_tags: tags,
            hash,
        };

        let buffer = self.get_or_create_thread_local_aggregator();

        {
            let mut aggregator = buffer.lock();
            let split = aggregator.split_borrow_timings();
            let result =
                match split.timings.entry(
                    lookup.hash,
                    |(key, _)| lookup.compare(key),
                    |(key, _)| key.hash,
                ) {
                    Occupied(mut entry) => entry.get_mut().1.record(value),
                    Vacant(entry) => {
                        let histogram_config = self
                            .histogram_configs
                            .get(lookup.metric.as_ref())
                            .unwrap_or(&self.default_histogram_config);
                        get_histogram_from_pool_config(split.pool_histograms, histogram_config)
                            .map_or(Ok(()), |mut histogram| {
                                let result = histogram.record(value);
                                if result.is_ok() {
                                    entry.insert((lookup.into_key(), histogram));
                                } else {
                                    // The value was rejected: the wrapper stays
                                    // empty, so it is recycled instead of being
                                    // inserted into the table.
                                    recycle_local_histogram(split.pool_histograms, histogram);
                                }
                                result
                            })
                    }
                };
            drop(aggregator);
            result
        }
    }

    fn record_timing_prepared(
        &self,
        prepared: &PreparedMetric<S>,
        value: u64,
    ) -> Result<(), RecordError> {
        let buffer = self.get_or_create_thread_local_aggregator();
        let mut aggregator = buffer.lock();
        let split = aggregator.split_borrow_timings();
        let entry_id = prepared.prepared_id();
        if let Some((_, histogram)) = split
            .timings
            .find_mut(prepared.hash(), |(key, _)| key.id == entry_id)
        {
            return histogram.record(value);
        }

        let result = match split.timings.entry(
            prepared.hash(),
            |(key, _)| match_prepared_agg_key(key, prepared),
            |(key, _)| key.hash,
        ) {
            Occupied(mut entry) => entry.get_mut().1.record(value),
            Vacant(entry) => {
                let histogram_config = self
                    .histogram_configs
                    .get(prepared.metric().as_ref())
                    .unwrap_or(&self.default_histogram_config);

                get_histogram_from_pool_config(split.pool_histograms, histogram_config).map_or(
                    Ok(()),
                    |mut histogram| {
                        let result = histogram.record(value);
                        if result.is_ok() {
                            entry.insert((to_agg_entry_key(prepared), histogram));
                        } else {
                            // The value was rejected: the wrapper stays empty,
                            // so it is recycled instead of being inserted into
                            // the table.
                            recycle_local_histogram(split.pool_histograms, histogram);
                        }
                        result
                    },
                )
            }
        };
        drop(aggregator);
        result
    }

    fn record_count_add(&self, metric: RylvStr<'_>, value: i64, tags: &mut [RylvTag<'_>]) {
        if tags.len() > 1 {
            tags.sort_unstable();
        }
        self.record_count_add_presorted(metric, value, tags);
    }

    #[inline]
    fn record_count_add_presorted(&self, metric: RylvStr<'_>, value: i64, tags: &[RylvTag<'_>]) {
        debug_assert!(tags.is_sorted());
        let lookup = build_lookup_key(metric, tags, &self.hasher_builder);
        let buffer = self.get_or_create_thread_local_aggregator();
        let mut aggregator = buffer.lock();

        match aggregator.count.entry(
            lookup.hash,
            |(key, _)| lookup.compare(key),
            |(key, _)| key.hash,
        ) {
            Occupied(mut entry) => {
                entry.get_mut().1 = entry.get_mut().1.saturating_add(value);
            }
            Vacant(entry) => {
                entry.insert((lookup.into_key(), value));
            }
        }
    }

    fn record_count_add_sorted(&self, metric: RylvStr<'_>, value: i64, tags: &SortedTags<S>) {
        let hash =
            combine_metric_tags_hash(&self.hasher_builder, metric.as_ref(), tags.tags_hash());
        let lookup = LookupKeySorted {
            metric,
            sorted_tags: tags,
            hash,
        };

        let buffer = self.get_or_create_thread_local_aggregator();
        let mut aggregator = buffer.lock();

        match aggregator.count.entry(
            lookup.hash,
            |(key, _)| lookup.compare(key),
            |(key, _)| key.hash,
        ) {
            Occupied(mut entry) => {
                entry.get_mut().1 = entry.get_mut().1.saturating_add(value);
            }
            Vacant(entry) => {
                entry.insert((lookup.into_key(), value));
            }
        }
    }

    fn record_count_add_prepared(&self, prepared: &PreparedMetric<S>, value: i64) {
        let buffer = self.get_or_create_thread_local_aggregator();
        let mut aggregator = buffer.lock();
        let entry_id = prepared.prepared_id();
        if let Some((_, existing)) = aggregator
            .count
            .find_mut(prepared.hash(), |(key, _)| key.id == entry_id)
        {
            *existing = existing.saturating_add(value);
            return;
        }
        match aggregator.count.entry(
            prepared.hash(),
            |(key, _)| match_prepared_agg_key(key, prepared),
            |(key, _)| key.hash,
        ) {
            Occupied(mut entry) => {
                entry.get_mut().1 = entry.get_mut().1.saturating_add(value);
            }
            Vacant(entry) => {
                entry.insert((to_agg_entry_key(prepared), value));
            }
        }
        drop(aggregator);
    }

    fn record_gauge(&self, metric: RylvStr<'_>, value: i64, tags: &mut [RylvTag<'_>]) {
        if tags.len() > 1 {
            tags.sort_unstable();
        }
        self.record_gauge_presorted(metric, value, tags);
    }

    #[inline]
    fn record_gauge_presorted(&self, metric: RylvStr<'_>, value: i64, tags: &[RylvTag<'_>]) {
        debug_assert!(tags.is_sorted());
        let lookup = build_lookup_key(metric, tags, &self.hasher_builder);
        let buffer = self.get_or_create_thread_local_aggregator();
        let mut aggregator = buffer.lock();

        match aggregator.gauge.entry(
            lookup.hash,
            |(key, _)| lookup.compare(key),
            |(key, _)| key.hash,
        ) {
            Occupied(mut entry) => {
                let gauge = &mut entry.get_mut().1;
                gauge.count += 1;
                gauge.sum += i128::from(value);
            }
            Vacant(entry) => {
                entry.insert((
                    lookup.into_key(),
                    GaugeStateHb {
                        sum: i128::from(value),
                        count: 1,
                    },
                ));
            }
        }
    }

    fn record_gauge_sorted(&self, metric: RylvStr<'_>, value: i64, tags: &SortedTags<S>) {
        let hash =
            combine_metric_tags_hash(&self.hasher_builder, metric.as_ref(), tags.tags_hash());
        let lookup = LookupKeySorted {
            metric,
            sorted_tags: tags,
            hash,
        };

        let buffer = self.get_or_create_thread_local_aggregator();
        let mut aggregator = buffer.lock();

        match aggregator.gauge.entry(
            lookup.hash,
            |(key, _)| lookup.compare(key),
            |(key, _)| key.hash,
        ) {
            Occupied(mut entry) => {
                let gauge = &mut entry.get_mut().1;
                gauge.count += 1;
                gauge.sum += i128::from(value);
            }
            Vacant(entry) => {
                entry.insert((
                    lookup.into_key(),
                    GaugeStateHb {
                        sum: i128::from(value),
                        count: 1,
                    },
                ));
            }
        }
    }

    fn record_gauge_prepared(&self, prepared: &PreparedMetric<S>, value: i64) {
        let buffer = self.get_or_create_thread_local_aggregator();
        let mut aggregator = buffer.lock();

        let entry_id = prepared.prepared_id();
        if let Some((_, gauge)) = aggregator
            .gauge
            .find_mut(prepared.hash(), |(key, _)| key.id == entry_id)
        {
            gauge.count += 1;
            gauge.sum += i128::from(value);
            return;
        }
        match aggregator.gauge.entry(
            prepared.hash(),
            |(key, _)| match_prepared_agg_key(key, prepared),
            |(key, _)| key.hash,
        ) {
            Occupied(mut entry) => {
                let gauge = &mut entry.get_mut().1;
                gauge.count += 1;
                gauge.sum += i128::from(value);
            }
            Vacant(entry) => {
                entry.insert((
                    to_agg_entry_key(prepared),
                    GaugeStateHb {
                        sum: i128::from(value),
                        count: 1,
                    },
                ));
            }
        }
        drop(aggregator);
    }

    fn record_gauge_last(&self, metric: RylvStr<'_>, value: i64, tags: &mut [RylvTag<'_>]) {
        if tags.len() > 1 {
            tags.sort_unstable();
        }
        self.record_gauge_last_presorted(metric, value, tags);
    }

    #[inline]
    fn record_gauge_last_presorted(&self, metric: RylvStr<'_>, value: i64, tags: &[RylvTag<'_>]) {
        debug_assert!(tags.is_sorted());
        let lookup = build_lookup_key(metric, tags, &self.hasher_builder);
        let buffer = self.get_or_create_thread_local_aggregator();
        let mut aggregator = buffer.lock();
        let state = Some(GaugeLastState {
            sequence: self.next_gauge_sequence.fetch_add(1, Ordering::Relaxed),
            value,
        });

        match aggregator.gauge_last.entry(
            lookup.hash,
            |(key, _)| lookup.compare(key),
            |(key, _)| key.hash,
        ) {
            Occupied(mut entry) => {
                entry.get_mut().1 = state;
            }
            Vacant(entry) => {
                entry.insert((lookup.into_key(), state));
            }
        }
    }

    fn record_gauge_last_sorted(&self, metric: RylvStr<'_>, value: i64, tags: &SortedTags<S>) {
        let hash =
            combine_metric_tags_hash(&self.hasher_builder, metric.as_ref(), tags.tags_hash());
        let lookup = LookupKeySorted {
            metric,
            sorted_tags: tags,
            hash,
        };

        let buffer = self.get_or_create_thread_local_aggregator();
        let mut aggregator = buffer.lock();
        let state = Some(GaugeLastState {
            sequence: self.next_gauge_sequence.fetch_add(1, Ordering::Relaxed),
            value,
        });

        match aggregator.gauge_last.entry(
            lookup.hash,
            |(key, _)| lookup.compare(key),
            |(key, _)| key.hash,
        ) {
            Occupied(mut entry) => {
                entry.get_mut().1 = state;
            }
            Vacant(entry) => {
                entry.insert((lookup.into_key(), state));
            }
        }
    }

    fn record_gauge_last_prepared(&self, prepared: &PreparedMetric<S>, value: i64) {
        let buffer = self.get_or_create_thread_local_aggregator();
        let mut aggregator = buffer.lock();
        let state = Some(GaugeLastState {
            sequence: self.next_gauge_sequence.fetch_add(1, Ordering::Relaxed),
            value,
        });

        let entry_id = prepared.prepared_id();
        if let Some((_, gauge)) = aggregator
            .gauge_last
            .find_mut(prepared.hash(), |(key, _)| key.id == entry_id)
        {
            *gauge = state;
            return;
        }
        match aggregator.gauge_last.entry(
            prepared.hash(),
            |(key, _)| match_prepared_agg_key(key, prepared),
            |(key, _)| key.hash,
        ) {
            Occupied(mut entry) => {
                entry.get_mut().1 = state;
            }
            Vacant(entry) => {
                entry.insert((to_agg_entry_key(prepared), state));
            }
        }
        drop(aggregator);
    }
}

/// Configuration options for the hashbrown + mutex TLS collector.
#[derive(Debug)]
pub struct TLSCollectorOptions<S = DefaultMetricHasher>
where
    S: BuildHasher + Clone,
{
    /// Prefix prepended verbatim to all metric names.
    pub stats_prefix: String,
    /// Per-metric histogram configuration for custom precision settings.
    pub histogram_configs: HashMap<String, HistogramConfig, S>,
    /// Default histogram configuration when metric-specific config is absent.
    pub default_histogram_config: HistogramConfig,
    /// Hasher builder used by internal aggregation maps.
    pub hasher_builder: S,
}

impl Default for TLSCollectorOptions<DefaultMetricHasher> {
    fn default() -> Self {
        Self {
            stats_prefix: String::new(),
            histogram_configs: HashMap::new(),
            default_histogram_config: HistogramConfig::default(),
            hasher_builder: DefaultMetricHasher::new(),
        }
    }
}

impl<S> MetricCollectorTrait for TLSCollector<S>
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
        let mut guard = tags.sorted_tags();
        self.record_histogram_presorted(metric, value, guard.as_mut())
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
        self.record_timing_presorted(metric, value, guard.as_mut())
            .map_err(histogram_record_error)
    }

    #[inline]
    fn count_typed<T: RylvTags + ?Sized>(&self, metric: RylvStr<'_>, tags: &T) {
        self.count_add_typed(metric, 1, tags);
    }

    #[inline]
    fn count_add_typed<T: RylvTags + ?Sized>(&self, metric: RylvStr<'_>, value: i64, tags: &T) {
        let mut guard = tags.sorted_tags();
        self.record_count_add_presorted(metric, value, guard.as_mut());
    }

    #[inline]
    fn gauge_avg_typed<T: RylvTags + ?Sized>(&self, metric: RylvStr<'_>, value: i64, tags: &T) {
        let mut guard = tags.sorted_tags();
        self.record_gauge_presorted(metric, value, guard.as_mut());
    }

    #[inline]
    fn gauge_typed<T: RylvTags + ?Sized>(&self, metric: RylvStr<'_>, value: i64, tags: &T) {
        let mut guard = tags.sorted_tags();
        self.record_gauge_last_presorted(metric, value, guard.as_mut());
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
        self.record_histogram(metric, value, tags.as_mut())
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
        self.record_count_add(metric, value, tags.as_mut());
    }

    #[inline]
    fn gauge_avg<'m, 't, TT>(&self, metric: RylvStr<'m>, value: i64, mut tags: TT)
    where
        TT: AsMut<[RylvTag<'t>]>,
    {
        self.record_gauge(metric, value, tags.as_mut());
    }

    #[inline]
    fn gauge<'m, 't, TT>(&self, metric: RylvStr<'m>, value: i64, mut tags: TT)
    where
        TT: AsMut<[RylvTag<'t>]>,
    {
        self.record_gauge_last(metric, value, tags.as_mut());
    }

    #[inline]
    fn timing<'m, 't, TT>(&self, metric: RylvStr<'m>, value: u64, mut tags: TT) -> MetricResult<()>
    where
        TT: AsMut<[RylvTag<'t>]>,
    {
        self.record_timing(metric, value, tags.as_mut())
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
        self.record_histogram_sorted(metric, value, &tags)
            .map_err(histogram_record_error)
    }

    #[inline]
    fn count_add_sorted(&self, metric: RylvStr<'_>, value: i64, tags: &SortedTags<S>) {
        let tags = tags.for_collector(&self.hasher_builder, self.collector_id);
        self.record_count_add_sorted(metric, value, &tags);
    }

    #[inline]
    fn gauge_avg_sorted(&self, metric: RylvStr<'_>, value: i64, tags: &SortedTags<S>) {
        let tags = tags.for_collector(&self.hasher_builder, self.collector_id);
        self.record_gauge_sorted(metric, value, &tags);
    }

    #[inline]
    fn gauge_sorted(&self, metric: RylvStr<'_>, value: i64, tags: &SortedTags<S>) {
        let tags = tags.for_collector(&self.hasher_builder, self.collector_id);
        self.record_gauge_last_sorted(metric, value, &tags);
    }

    #[inline]
    fn timing_sorted(
        &self,
        metric: RylvStr<'_>,
        value: u64,
        tags: &SortedTags<S>,
    ) -> MetricResult<()> {
        let tags = tags.for_collector(&self.hasher_builder, self.collector_id);
        self.record_timing_sorted(metric, value, &tags)
            .map_err(histogram_record_error)
    }

    #[cold]
    fn prepare_sorted_tags<'a>(
        &self,
        tags: impl IntoIterator<Item = RylvTag<'a>>,
    ) -> SortedTags<Self::Hasher> {
        SortedTags::new_for_collector(tags, &self.hasher_builder, self.collector_id)
    }

    #[cold]
    fn prepare_metric(
        &self,
        metric: RylvStr<'_>,
        tags: SortedTags<Self::Hasher>,
    ) -> PreparedMetric<Self::Hasher> {
        let metric = metric.into_static();
        PreparedMetric::new_for_collector(metric, tags, &self.hasher_builder, self.collector_id)
    }

    #[inline]
    fn histogram_prepared(
        &self,
        prepared: &PreparedMetric<Self::Hasher>,
        value: u64,
    ) -> MetricResult<()> {
        let prepared = prepared.for_collector(&self.hasher_builder, self.collector_id);
        self.record_histogram_prepared(&prepared, value)
            .map_err(histogram_record_error)
    }

    #[inline]
    fn count_add_prepared(&self, prepared: &PreparedMetric<Self::Hasher>, value: i64) {
        let prepared = prepared.for_collector(&self.hasher_builder, self.collector_id);
        self.record_count_add_prepared(&prepared, value);
    }

    #[inline]
    fn gauge_avg_prepared(&self, prepared: &PreparedMetric<Self::Hasher>, value: i64) {
        let prepared = prepared.for_collector(&self.hasher_builder, self.collector_id);
        self.record_gauge_prepared(&prepared, value);
    }

    #[inline]
    fn gauge_prepared(&self, prepared: &PreparedMetric<Self::Hasher>, value: i64) {
        let prepared = prepared.for_collector(&self.hasher_builder, self.collector_id);
        self.record_gauge_last_prepared(&prepared, value);
    }

    #[inline]
    fn timing_prepared(
        &self,
        prepared: &PreparedMetric<Self::Hasher>,
        value: u64,
    ) -> MetricResult<()> {
        let prepared = prepared.for_collector(&self.hasher_builder, self.collector_id);
        self.record_timing_prepared(&prepared, value)
            .map_err(histogram_record_error)
    }
}

impl<S> MetricCollectorTrait for &TLSCollector<S>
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
    fn prepare_sorted_tags<'a>(
        &self,
        tags: impl IntoIterator<Item = RylvTag<'a>>,
    ) -> SortedTags<Self::Hasher> {
        (*self).prepare_sorted_tags(tags)
    }

    #[cold]
    fn prepare_metric(
        &self,
        metric: RylvStr<'_>,
        tags: SortedTags<Self::Hasher>,
    ) -> PreparedMetric<Self::Hasher> {
        (*self).prepare_metric(metric, tags)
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

impl<S> DrainMetricCollectorTrait for TLSCollector<S>
where
    S: BuildHasher + Clone + Send + Sync + 'static,
{
    type Drain<'a>
        = TLSDrain<'a, S>
    where
        Self: 'a;

    #[cold]
    fn try_begin_drain(&self) -> Option<Self::Drain<'_>> {
        Some(self.begin_drain())
    }
}

impl<S> DrainMetricCollectorTrait for &TLSCollector<S>
where
    S: BuildHasher + Clone + Send + Sync + 'static,
{
    type Drain<'a>
        = TLSDrain<'a, S>
    where
        Self: 'a;

    #[cold]
    fn try_begin_drain(&self) -> Option<Self::Drain<'_>> {
        Some((*self).begin_drain())
    }
}

fn build_lookup_key<'a, S>(
    metric: RylvStr<'a>,
    tags: &'a [RylvTag<'a>],
    hasher_builder: &S,
) -> LookupKey<'a>
where
    S: BuildHasher,
{
    let tags_hash = hash_tags(hasher_builder, tags);
    let hash = combine_metric_tags_hash(hasher_builder, metric.as_ref(), tags_hash);
    LookupKey {
        metric,
        tags,
        tags_hash,
        hash,
    }
}

fn match_prepared_agg_key<S>(key: &AggregatorEntryKey<S>, prepared: &PreparedMetric<S>) -> bool
where
    S: BuildHasher + Clone,
{
    if key.fingerprint != prepared.fingerprint() {
        return false;
    }
    key.metric.as_ref() == prepared.metric().as_ref() && &key.tags == prepared.tags()
}

fn merge_local_aggregator_into_global_hashbrown<S>(
    local: &mut LocalAggregatorHb<S>,
    global: &mut GlobalAggregatorHb<S>,
    pool_specs: &[HistogramPoolSpec],
    to_remove: &mut Vec<RemoveKey>,
) where
    S: BuildHasher + Clone,
{
    to_remove.clear();
    for (key, value) in &mut local.count {
        let val = *value;
        if val == 0 {
            to_remove.push(key.remove_key());
            continue;
        }

        *value = 0;
        match global
            .count
            .entry(key.hash, |(existing, _)| existing == key, |(k, _)| k.hash)
        {
            Occupied(mut entry) => {
                entry.get_mut().1 = entry.get_mut().1.saturating_add(val);
            }
            Vacant(entry) => {
                entry.insert((key.clone(), val));
            }
        }
    }

    remove_from_table(&mut local.count, to_remove);

    for (key, value) in &mut local.gauge {
        if value.count == 0 {
            to_remove.push(key.remove_key());
            continue;
        }

        match global
            .gauge
            .entry(key.hash, |(existing, _)| existing == key, |(k, _)| k.hash)
        {
            Occupied(mut entry) => {
                let existing = &mut entry.get_mut().1;
                existing.sum += value.sum;
                existing.count += value.count;
            }
            Vacant(entry) => {
                entry.insert((key.clone(), *value));
            }
        }

        value.count = 0;
        value.sum = 0;
    }

    remove_from_table(&mut local.gauge, to_remove);

    for (key, value) in &mut local.gauge_last {
        let Some(state) = *value else {
            to_remove.push(key.remove_key());
            continue;
        };

        match global
            .gauge_last
            .entry(key.hash, |(existing, _)| existing == key, |(k, _)| k.hash)
        {
            Occupied(mut entry) => {
                let current = &mut entry.get_mut().1;
                if current.is_none_or(|current| current.sequence < state.sequence) {
                    *current = Some(state);
                }
            }
            Vacant(entry) => {
                entry.insert((key.clone(), Some(state)));
            }
        }

        *value = None;
    }

    remove_from_table(&mut local.gauge_last, to_remove);

    merge_histogram_table_into_global(
        &mut local.histograms,
        &mut global.histograms,
        &mut local.pool_histograms,
        &mut global.pool_histograms,
        pool_specs,
        to_remove,
    );

    merge_histogram_table_into_global(
        &mut local.timings,
        &mut global.timings,
        &mut local.pool_histograms,
        &mut global.pool_histograms,
        pool_specs,
        to_remove,
    );
}

fn merge_histogram_table_into_global<S>(
    local_table: &mut HashTable<(AggregatorEntryKey<S>, HistogramWrapper)>,
    global_table: &mut HashTable<(AggregatorEntryKey<S>, HistogramWrapper)>,
    local_pool: &mut [Vec<HistogramWrapper>],
    global_pool: &mut [Vec<HistogramWrapper>],
    pool_specs: &[HistogramPoolSpec],
    to_remove: &mut Vec<RemoveKey>,
) where
    S: BuildHasher + Clone,
{
    to_remove.clear();
    for (key, local_histo) in &mut *local_table {
        if local_histo.histogram.is_empty() {
            to_remove.push(key.remove_key());
            continue;
        }

        match global_table.entry(key.hash, |(existing, _)| key == existing, |(k, _)| k.hash) {
            Occupied(mut entry) => {
                let global_histo = &mut entry.get_mut().1;
                if let Err(err) = global_histo.histogram.add(&local_histo.histogram) {
                    error!("Fail to merge histogram: {err}");
                } else {
                    global_histo.min = min(global_histo.min, local_histo.min);
                    global_histo.max = max(global_histo.max, local_histo.max);
                    global_histo.sum += local_histo.sum;
                }
            }
            Vacant(entry) => {
                if let Some(fresh_histogram) =
                    get_fresh_histogram_for_merge(local_pool, global_pool, pool_specs, local_histo)
                {
                    let owned = std::mem::replace(local_histo, fresh_histogram);
                    entry.insert((key.clone(), owned));
                } else {
                    error!("Fail to allocate histogram while merging local aggregator");
                    continue;
                }
            }
        }
        local_histo.reset();
    }

    remove_from_table_callback(local_table, to_remove, |histogram_wrapper| {
        let index = histogram_wrapper.pool_id;
        debug_assert!(index < local_pool.len());
        recycle_local_histogram(local_pool, histogram_wrapper);
    });
}

fn remove_from_table<S: BuildHasher + Clone, V>(
    table: &mut HashTable<(AggregatorEntryKey<S>, V)>,
    to_remove: &mut Vec<RemoveKey>,
) {
    remove_from_table_callback(table, to_remove, |_| ());
}

fn remove_from_table_callback<S: BuildHasher + Clone, V>(
    table: &mut HashTable<(AggregatorEntryKey<S>, V)>,
    to_remove: &mut Vec<RemoveKey>,
    mut on_removed: impl FnMut(V),
) {
    for key in to_remove.iter() {
        if let Occupied(entry) = table.entry(key.hash, |k| key.id == k.0.id, |k| k.0.hash) {
            let (value, _) = entry.remove();
            on_removed(value.1);
        }
    }
    to_remove.clear();
}

/// Owns one drained generation, recycling it after all frame borrows end.
pub struct TLSDrain<'a, S>
where
    S: BuildHasher + Clone + Send + Sync + 'static,
{
    collector: &'a TLSCollector<S>,
    aggregator: Option<GlobalAggregatorHb<S>>,
}

/// Cursor borrowing a detached TLS aggregator.
pub struct TLSFrames<'a, S>
where
    S: BuildHasher + Clone + Send + Sync + 'static,
{
    prefix: &'a str,
    stage: DrainStage,
    count_iter: Option<hashbrown::hash_table::IterMut<'a, (AggregatorEntryKey<S>, i64)>>,
    gauge_iter: Option<hashbrown::hash_table::IterMut<'a, (AggregatorEntryKey<S>, GaugeStateHb)>>,
    gauge_last_iter:
        Option<hashbrown::hash_table::IterMut<'a, (AggregatorEntryKey<S>, Option<GaugeLastState>)>>,
    histogram_iter:
        Option<hashbrown::hash_table::IterMut<'a, (AggregatorEntryKey<S>, HistogramWrapper)>>,
    timing_iter:
        Option<hashbrown::hash_table::IterMut<'a, (AggregatorEntryKey<S>, HistogramWrapper)>>,
    keys_to_remove: &'a mut Vec<(DrainStage, RemoveKey)>,
    pending_histogram: Option<PendingHistogram<'a>>,
    pending_timing: Option<PendingHistogram<'a>>,
}

impl<'a, S> TLSDrain<'a, S>
where
    S: BuildHasher + Clone + Send + Sync,
{
    const fn new(collector: &'a TLSCollector<S>, aggregator: GlobalAggregatorHb<S>) -> Self {
        Self {
            collector,
            aggregator: Some(aggregator),
        }
    }
}

impl<S> MetricDrain for TLSDrain<'_, S>
where
    S: BuildHasher + Clone + Send + Sync + 'static,
{
    type Cursor<'a>
        = TLSFrames<'a, S>
    where
        Self: 'a;

    #[allow(clippy::unreachable)]
    fn frames(&mut self) -> Self::Cursor<'_> {
        let Some(global) = self.aggregator.as_mut() else {
            unreachable!("drained aggregator is only taken during drop");
        };
        TLSFrames {
            prefix: &self.collector.stats_prefix,
            stage: DrainStage::Count,
            count_iter: Some(global.count.iter_mut()),
            gauge_iter: Some(global.gauge.iter_mut()),
            gauge_last_iter: Some(global.gauge_last.iter_mut()),
            histogram_iter: Some(global.histograms.iter_mut()),
            timing_iter: Some(global.timings.iter_mut()),
            keys_to_remove: &mut global.key_to_remove,
            pending_histogram: None,
            pending_timing: None,
        }
    }
}

impl<'a, S> TLSFrames<'a, S>
where
    S: BuildHasher + Clone + Send + Sync,
{
    fn emit_count_metric(&mut self) -> Option<MetricFrameRef<'a>> {
        if let Some(iter) = self.count_iter.as_mut() {
            for entry in iter.by_ref() {
                let key = &mut entry.0;
                let value = entry.1;
                if value == 0 {
                    self.keys_to_remove.push((self.stage, key.remove_key()));
                    continue;
                }

                let (metric, tags) = (key.metric.as_ref(), key.tags.wire_tags());

                entry.1 = 0;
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
                let key = &mut entry.0;
                let gauge = &mut entry.1;
                let count = gauge.count;
                if count == 0 {
                    self.keys_to_remove.push((self.stage, key.remove_key()));
                    continue;
                }

                #[allow(clippy::cast_precision_loss)]
                let value = gauge.sum as f64 / count as f64;
                let (metric, tags) = (key.metric.as_ref(), key.tags.wire_tags());
                gauge.sum = 0;
                gauge.count = 0;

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
                let key = &mut entry.0;
                let gauge_val = &mut entry.1;
                let Some(state) = gauge_val.take() else {
                    self.keys_to_remove.push((self.stage, key.remove_key()));
                    continue;
                };

                let (metric, tags) = (key.metric.as_ref(), key.tags.wire_tags());

                return Some(MetricFrameRef {
                    prefix: self.prefix,
                    metric,
                    suffix: MetricSuffix::None,
                    tags,
                    value: MetricValue::Int(state.value),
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
                let key = &mut histogram_entry.0;
                let histo_wrapper = &mut histogram_entry.1;
                if histo_wrapper.histogram.is_empty() {
                    self.keys_to_remove.push((self.stage, key.remove_key()));
                    continue;
                }

                let (metric, tags) = (key.metric.as_ref(), key.tags.wire_tags());

                let pending = PendingHistogram {
                    metric,
                    tags,
                    entry: histo_wrapper,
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
            let histo_wrapper = &mut *pending.entry;
            let percentile_count = histo_wrapper.percentiles.len();
            let frame = match pending.step {
                0 => {
                    pending.step += 1;
                    if histo_wrapper.emits(HistogramBaseMetric::Count) {
                        Some(MetricFrameRef {
                            prefix: self.prefix,
                            metric: pending.metric,
                            suffix: MetricSuffix::Static(".count"),
                            tags: pending.tags,
                            value: MetricValue::Int(histo_wrapper.histogram.len().cast_signed()),
                            kind: MetricKind::Count,
                        })
                    } else {
                        None
                    }
                }
                1 => {
                    pending.step += 1;
                    if histo_wrapper.emits(HistogramBaseMetric::Min) {
                        Some(MetricFrameRef {
                            prefix: self.prefix,
                            metric: pending.metric,
                            suffix: MetricSuffix::Static(".min"),
                            tags: pending.tags,
                            value: MetricValue::Int(histo_wrapper.min.cast_signed()),
                            kind: MetricKind::Gauge,
                        })
                    } else {
                        None
                    }
                }
                2 => {
                    pending.step += 1;
                    if histo_wrapper.emits(HistogramBaseMetric::Avg) {
                        Some(MetricFrameRef {
                            prefix: self.prefix,
                            metric: pending.metric,
                            suffix: MetricSuffix::Static(".avg"),
                            tags: pending.tags,
                            value: MetricValue::Float(histo_wrapper.mean()),
                            kind: MetricKind::Gauge,
                        })
                    } else {
                        None
                    }
                }
                index if index < 3 + percentile_count => {
                    pending.step += 1;
                    let percentile_index = index - 3;
                    let percentile = histo_wrapper.percentiles[percentile_index];
                    Some(MetricFrameRef {
                        prefix: self.prefix,
                        metric: pending.metric,
                        suffix: MetricSuffix::Percentile(percentile),
                        tags: pending.tags,
                        value: MetricValue::Int(
                            histo_wrapper
                                .histogram
                                .value_at_quantile(percentile)
                                .clamp(histo_wrapper.min, histo_wrapper.max)
                                .cast_signed(),
                        ),
                        kind: MetricKind::Gauge,
                    })
                }
                index if index == 3 + percentile_count => {
                    pending.step += 1;
                    if histo_wrapper.emits(HistogramBaseMetric::Max) {
                        Some(MetricFrameRef {
                            prefix: self.prefix,
                            metric: pending.metric,
                            suffix: MetricSuffix::Static(".max"),
                            tags: pending.tags,
                            value: MetricValue::Int(histo_wrapper.max.cast_signed()),
                            kind: MetricKind::Gauge,
                        })
                    } else {
                        None
                    }
                }
                _ => {
                    histo_wrapper.reset();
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
                let key = &mut timing_entry.0;
                let histo_wrapper = &mut timing_entry.1;
                if histo_wrapper.histogram.is_empty() {
                    self.keys_to_remove.push((self.stage, key.remove_key()));
                    continue;
                }

                let (metric, tags) = (key.metric.as_ref(), key.tags.wire_tags());

                let pending = PendingHistogram {
                    metric,
                    tags,
                    entry: histo_wrapper,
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
            let histo_wrapper = &mut *pending.entry;
            let percentile_count = histo_wrapper.percentiles.len();
            let frame = match pending.step {
                0 => {
                    pending.step += 1;
                    if histo_wrapper.emits(HistogramBaseMetric::Count) {
                        Some(MetricFrameRef {
                            prefix: self.prefix,
                            metric: pending.metric,
                            suffix: MetricSuffix::Static(".count"),
                            tags: pending.tags,
                            value: MetricValue::Int(histo_wrapper.histogram.len().cast_signed()),
                            kind: MetricKind::Count,
                        })
                    } else {
                        None
                    }
                }
                1 => {
                    pending.step += 1;
                    if histo_wrapper.emits(HistogramBaseMetric::Min) {
                        Some(MetricFrameRef {
                            prefix: self.prefix,
                            metric: pending.metric,
                            suffix: MetricSuffix::Static(".min"),
                            tags: pending.tags,
                            value: MetricValue::Int(histo_wrapper.min.cast_signed()),
                            kind: MetricKind::Timing,
                        })
                    } else {
                        None
                    }
                }
                2 => {
                    pending.step += 1;
                    if histo_wrapper.emits(HistogramBaseMetric::Avg) {
                        Some(MetricFrameRef {
                            prefix: self.prefix,
                            metric: pending.metric,
                            suffix: MetricSuffix::Static(".avg"),
                            tags: pending.tags,
                            value: MetricValue::Float(histo_wrapper.mean()),
                            kind: MetricKind::Timing,
                        })
                    } else {
                        None
                    }
                }
                index if index < 3 + percentile_count => {
                    pending.step += 1;
                    let percentile_index = index - 3;
                    let percentile = histo_wrapper.percentiles[percentile_index];
                    Some(MetricFrameRef {
                        prefix: self.prefix,
                        metric: pending.metric,
                        suffix: MetricSuffix::Percentile(percentile),
                        tags: pending.tags,
                        value: MetricValue::Int(
                            histo_wrapper
                                .histogram
                                .value_at_quantile(percentile)
                                .clamp(histo_wrapper.min, histo_wrapper.max)
                                .cast_signed(),
                        ),
                        kind: MetricKind::Timing,
                    })
                }
                index if index == 3 + percentile_count => {
                    pending.step += 1;
                    if histo_wrapper.emits(HistogramBaseMetric::Max) {
                        Some(MetricFrameRef {
                            prefix: self.prefix,
                            metric: pending.metric,
                            suffix: MetricSuffix::Static(".max"),
                            tags: pending.tags,
                            value: MetricValue::Int(histo_wrapper.max.cast_signed()),
                            kind: MetricKind::Timing,
                        })
                    } else {
                        None
                    }
                }
                _ => {
                    histo_wrapper.reset();
                    return None;
                }
            };

            if let Some(frame) = frame {
                self.pending_timing = Some(pending);
                return Some(frame);
            }
        }
    }
}

impl<S> Drop for TLSDrain<'_, S>
where
    S: BuildHasher + Clone + Send + Sync + 'static,
{
    #[cold]
    fn drop(&mut self) {
        if let Some(mut aggregator) = self.aggregator.take() {
            for (stage, key) in aggregator.key_to_remove.drain(..) {
                match stage {
                    DrainStage::Count => remove_drained_key(&mut aggregator.count, &key),
                    DrainStage::Gauge => remove_drained_key(&mut aggregator.gauge, &key),
                    DrainStage::GaugeLast => remove_drained_key(&mut aggregator.gauge_last, &key),
                    DrainStage::Histogram | DrainStage::Timing => {
                        let table = if stage == DrainStage::Histogram {
                            &mut aggregator.histograms
                        } else {
                            &mut aggregator.timings
                        };
                        if let Some((_, histogram)) = take_drained_key(table, &key) {
                            let pool = &mut aggregator.pool_histograms[histogram.pool_id];
                            if MAX_RECYCLED_GLOBAL_HISTOGRAMS_PER_POOL
                                .is_none_or(|cap| pool.len() < cap)
                            {
                                pool.push(histogram);
                            }
                        }
                    }
                    DrainStage::Done => {}
                }
            }
            self.collector.recycle_global(aggregator);
        }
    }
}

fn take_drained_key<S: BuildHasher + Clone, V>(
    table: &mut HashTable<(AggregatorEntryKey<S>, V)>,
    key: &RemoveKey,
) -> Option<(AggregatorEntryKey<S>, V)> {
    table
        .find_entry(key.hash, |(k, _)| k.id == key.id)
        .ok()
        .map(|entry| entry.remove().0)
}

fn remove_drained_key<S: BuildHasher + Clone, V>(
    table: &mut HashTable<(AggregatorEntryKey<S>, V)>,
    key: &RemoveKey,
) {
    let _ = take_drained_key(table, key);
}

struct PendingHistogram<'a> {
    metric: &'a str,
    tags: &'a str,
    entry: &'a mut HistogramWrapper,
    step: usize,
}

impl<'a, S> TLSFrames<'a, S>
where
    S: BuildHasher + Clone + Send + Sync + 'static,
{
    fn next_frame(&mut self) -> Option<MetricFrameRef<'a>> {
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

impl<'a, S> Iterator for TLSFrames<'a, S>
where
    S: BuildHasher + Clone + Send + Sync + 'static,
{
    type Item = MetricFrameRef<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_frame()
    }
}

#[cfg(test)]
mod quint_conformance;

#[cfg(test)]
mod tests {
    use super::{
        build_lookup_key, get_histogram_from_pool, get_histogram_from_pool_config,
        merge_local_aggregator_into_global_hashbrown, recycle_local_histogram, GaugeLastState,
        GaugeStateHb, GlobalAggregatorHb, LocalAggregatorHb, TLSCollector, TLSCollectorOptions,
        TLSDrain, MAX_RECYCLED_GLOBAL_HISTOGRAMS_PER_POOL, MAX_RECYCLED_LOCAL_HISTOGRAMS_PER_POOL,
    };
    use crate::dogstats::aggregator::HistogramWrapper;
    use crate::dogstats::collector::{
        DrainMetricCollectorTrait, MetricDrain, MetricKind, MetricSuffix,
    };
    use crate::dogstats::format::{format_percentile_suffix, format_value};
    use crate::dogstats::histogram_config::{
        resolve_histogram_configs, Bounds, HistogramBaseMetric, HistogramBaseMetrics,
        HistogramConfig,
    };
    use crate::{MetricCollectorTrait, RylvStr, RylvTag};
    use hdrhistogram::Histogram;
    use itoa::Buffer;
    use std::collections::HashMap;
    use std::sync::mpsc;
    use std::sync::Arc;

    fn percentile_suffix(percentile: f64) -> String {
        format_percentile_suffix(percentile)
    }

    fn format_drained_lines(mut drain: impl MetricDrain) -> Vec<String> {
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

    fn drain_metrics_now<S>(collector: &TLSCollector<S>) -> Vec<String>
    where
        S: std::hash::BuildHasher + Clone + Send + Sync + 'static,
    {
        let drain = collector
            .try_begin_drain()
            .expect("tls drain should be available");
        format_drained_lines(drain)
    }

    #[test]
    fn foreign_sorted_and_prepared_keys_join_the_local_series() {
        let source = TLSCollector::new(TLSCollectorOptions::default());
        let target = TLSCollector::new(TLSCollectorOptions::default());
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

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct TlsRetainedStateSnapshot {
        active_global_capacity: usize,
        active_global_pool_capacity: usize,
        recycled_global_capacity: usize,
        recycled_global_pool_capacity: usize,
        recycled_global_count: usize,
        local_capacity: usize,
        local_pool_capacity: usize,
        recycled_local_capacity: usize,
        recycled_local_pool_capacity: usize,
        recycled_local_count: usize,
        recycled_remove_key_capacity: usize,
    }

    impl TlsRetainedStateSnapshot {
        fn from_collector<S>(collector: &TLSCollector<S>) -> Self
        where
            S: std::hash::BuildHasher + Clone + Send,
        {
            let active_global = collector.global_aggregator.lock();
            let active_global_capacity = table_capacity(
                active_global.count.capacity(),
                active_global.gauge.capacity(),
                active_global.histograms.capacity(),
            );
            let active_global_pool_capacity = pool_capacity(&active_global.pool_histograms);
            drop(active_global);

            let recycled_global = collector.recycled_global_aggregators.lock();
            let recycled_global_capacity = recycled_global
                .iter()
                .map(|global| {
                    table_capacity(
                        global.count.capacity(),
                        global.gauge.capacity(),
                        global.histograms.capacity(),
                    )
                })
                .sum();
            let recycled_global_pool_capacity = recycled_global
                .iter()
                .map(|global| pool_capacity(&global.pool_histograms))
                .sum();
            let recycled_global_count = recycled_global.len();
            drop(recycled_global);

            let mut local_capacity = 0;
            let mut local_pool_capacity = 0;
            for buffer in &collector.buffers {
                let local = buffer.lock();
                local_capacity += table_capacity(
                    local.count.capacity(),
                    local.gauge.capacity(),
                    local.histograms.capacity(),
                );
                local_pool_capacity += pool_capacity(&local.pool_histograms);
            }

            let recycled_local = collector.recycled_local_aggregators.lock();
            let recycled_local_capacity = recycled_local
                .iter()
                .map(|local| {
                    table_capacity(
                        local.count.capacity(),
                        local.gauge.capacity(),
                        local.histograms.capacity(),
                    )
                })
                .sum();
            let recycled_local_pool_capacity = recycled_local
                .iter()
                .map(|local| pool_capacity(&local.pool_histograms))
                .sum();
            let recycled_local_count = recycled_local.len();
            drop(recycled_local);

            let recycled_remove_key_capacity = collector
                .recycled_remove_keys
                .lock()
                .iter()
                .map(Vec::capacity)
                .sum();

            Self {
                active_global_capacity,
                active_global_pool_capacity,
                recycled_global_capacity,
                recycled_global_pool_capacity,
                recycled_global_count,
                local_capacity,
                local_pool_capacity,
                recycled_local_capacity,
                recycled_local_pool_capacity,
                recycled_local_count,
                recycled_remove_key_capacity,
            }
        }
    }

    fn table_capacity(count: usize, gauge: usize, histogram: usize) -> usize {
        count + gauge + histogram
    }

    fn pool_capacity(pools: &[Vec<HistogramWrapper>]) -> usize {
        pools.iter().map(Vec::capacity).sum()
    }

    fn assert_regular_reference_lines(lines: &[String]) {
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

    fn insert_local_entries(
        local: &mut LocalAggregatorHb<crate::DefaultMetricHasher>,
        resolved: &crate::dogstats::histogram_config::ResolvedHistogramConfigs<
            crate::DefaultMetricHasher,
        >,
        hasher: &crate::DefaultMetricHasher,
    ) {
        let count_key = build_lookup_key(
            RylvStr::from_static("requests"),
            &[RylvTag::from_static("a:1")],
            hasher,
        )
        .into_key_with_id(10);
        local
            .count
            .entry(
                count_key.hash,
                |(key, _)| key == &count_key,
                |(key, _)| key.hash,
            )
            .insert((count_key, 5));

        let zero_count_key = build_lookup_key(
            RylvStr::from_static("empty_requests"),
            &[RylvTag::from_static("a:1")],
            hasher,
        )
        .into_key_with_id(11);
        local
            .count
            .entry(
                zero_count_key.hash,
                |(key, _)| key == &zero_count_key,
                |(key, _)| key.hash,
            )
            .insert((zero_count_key, 0));

        let gauge_key = build_lookup_key(
            RylvStr::from_static("load"),
            &[RylvTag::from_static("a:1")],
            hasher,
        )
        .into_key_with_id(12);
        local
            .gauge
            .entry(
                gauge_key.hash,
                |(key, _)| key == &gauge_key,
                |(key, _)| key.hash,
            )
            .insert((gauge_key, GaugeStateHb { sum: 30, count: 2 }));

        let zero_gauge_key = build_lookup_key(
            RylvStr::from_static("empty_load"),
            &[RylvTag::from_static("a:1")],
            hasher,
        )
        .into_key_with_id(13);
        local
            .gauge
            .entry(
                zero_gauge_key.hash,
                |(key, _)| key == &zero_gauge_key,
                |(key, _)| key.hash,
            )
            .insert((zero_gauge_key, GaugeStateHb { sum: 0, count: 0 }));

        let hist_key = build_lookup_key(
            RylvStr::from_static("latency"),
            &[RylvTag::from_static("a:1")],
            hasher,
        )
        .into_key_with_id(14);
        let mut histogram = get_histogram_from_pool_config(
            &mut local.pool_histograms,
            &resolved.default_histogram_config,
        )
        .unwrap();
        histogram.record(40).unwrap();
        histogram.record(60).unwrap();
        local
            .histograms
            .entry(
                hist_key.hash,
                |(key, _)| key == &hist_key,
                |(key, _)| key.hash,
            )
            .insert((hist_key, histogram));

        let empty_hist_key = build_lookup_key(
            RylvStr::from_static("empty_latency"),
            &[RylvTag::from_static("a:1")],
            hasher,
        )
        .into_key_with_id(15);
        let empty_histogram = get_histogram_from_pool_config(
            &mut local.pool_histograms,
            &resolved.default_histogram_config,
        )
        .unwrap();
        local
            .histograms
            .entry(
                empty_hist_key.hash,
                |(key, _)| key == &empty_hist_key,
                |(key, _)| key.hash,
            )
            .insert((empty_hist_key, empty_histogram));
    }

    #[test]
    fn get_histogram_from_pool_reuses_available_entry() {
        let mut pool_histograms = vec![vec![HistogramWrapper {
            pool_id: 0,
            min: 10,
            max: 20,
            sum: 0,
            histogram: Histogram::new_with_bounds(1, u64::MAX, 3).unwrap(),
            percentiles: Arc::from([0.99_f64]),
            emit_base_metrics: HistogramBaseMetrics::NONE,
        }]];

        let wrapper = get_histogram_from_pool(
            &mut pool_histograms,
            0,
            crate::SigFig::default(),
            Bounds::default(),
            Arc::from([0.5_f64, 0.95_f64]),
            HistogramBaseMetrics::only(HistogramBaseMetric::Count),
        )
        .unwrap();

        assert!(pool_histograms[0].is_empty());
        assert_eq!(wrapper.pool_id, 0);
        assert_eq!(wrapper.min, 10);
        assert_eq!(wrapper.max, 20);
        assert_eq!(wrapper.percentiles.as_ref(), &[0.5, 0.95]);
        assert!(wrapper.emits(HistogramBaseMetric::Count));
    }

    #[test]
    fn tls_collector_drains_sorted_and_prepared_metrics() {
        let collector = TLSCollector::new(TLSCollectorOptions {
            stats_prefix: "tls.".to_string(),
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
                "tls.latency.95percentile:60|g|#a:1,b:2\n".to_string(),
                "tls.latency.99percentile:60|g|#a:1,b:2\n".to_string(),
                "tls.latency.avg:50|g|#a:1,b:2\n".to_string(),
                "tls.latency.count:2|c|#a:1,b:2\n".to_string(),
                "tls.latency.max:60|g|#a:1,b:2\n".to_string(),
                "tls.latency.min:40|g|#a:1,b:2\n".to_string(),
                "tls.load:15|g|#a:1,b:2\n".to_string(),
                "tls.requests:5|c|#a:1,b:2\n".to_string(),
            ]
        );
        assert_eq!(drain_metrics_now(&collector), Vec::<String>::new());
    }

    #[test]
    fn tls_collector_count_saturates_at_i64_extremes() {
        let collector = TLSCollector::new(TLSCollectorOptions {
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
    fn tls_count_merge_saturates_at_i64_max_across_threads() {
        let collector = TLSCollector::new(TLSCollectorOptions {
            stats_prefix: "merge.".to_string(),
            ..Default::default()
        });

        // Two threads accumulate i64::MAX each on the same metric; the drain
        // merges both thread-local aggregators into the global one, which must
        // saturate instead of wrapping to -2.
        std::thread::scope(|scope| {
            for _ in 0..2 {
                let collector = &collector;
                scope.spawn(move || {
                    collector.count_add(
                        RylvStr::from_static("requests"),
                        i64::MAX,
                        &mut [RylvTag::from_static("a:1")],
                    );
                });
            }
        });

        assert_eq!(
            drain_metrics_now(&collector),
            vec!["merge.requests:9223372036854775807|c|#a:1\n".to_string()]
        );
        assert_eq!(drain_metrics_now(&collector), Vec::<String>::new());
    }

    #[test]
    fn tls_collector_drain_clears_metrics_on_second_drain() {
        let collector = TLSCollector::new(TLSCollectorOptions {
            stats_prefix: "drain.".to_string(),
            ..Default::default()
        });

        collector.count(
            RylvStr::from_static("requests"),
            &mut [RylvTag::from_static("env:test")],
        );

        let first = drain_metrics_now(&collector);
        assert_ne!(first, Vec::<String>::new());

        let second = drain_metrics_now(&collector);
        assert_eq!(second, Vec::<String>::new());

        let third = drain_metrics_now(&collector);
        assert_eq!(third, Vec::<String>::new());
    }

    #[test]
    fn tls_repeated_same_metric_drains_converge_retained_state() {
        const METRIC_COUNT: usize = 256;
        const ROUNDS: usize = 6;

        let collector = TLSCollector::new(TLSCollectorOptions {
            stats_prefix: "steady.".to_string(),
            ..Default::default()
        });
        let metrics: Vec<&'static str> = (0..METRIC_COUNT)
            .map(|i| format!("steady.metric.{i}").leak() as &'static str)
            .collect();
        let tags: Vec<&'static str> = (0..METRIC_COUNT)
            .map(|i| format!("id:{i}").leak() as &'static str)
            .collect();

        let mut previous_frame_count = None;
        let mut previous_snapshot = None;
        for round in 0..ROUNDS {
            for (index, (&metric, &tag)) in metrics.iter().zip(tags.iter()).enumerate() {
                collector.count_add(
                    RylvStr::from_static(metric),
                    1,
                    &mut [RylvTag::from_static(tag)],
                );
                #[allow(clippy::cast_possible_wrap)] // test indices are small
                let index = index as i64;
                collector.gauge(
                    RylvStr::from_static(metric),
                    index,
                    &mut [RylvTag::from_static(tag)],
                );
                let _ = collector.histogram(
                    RylvStr::from_static(metric),
                    index.unsigned_abs() + 1,
                    &mut [RylvTag::from_static(tag)],
                );
            }

            let frame_count = collector
                .try_begin_drain()
                .expect("tls drain should be available")
                .count_frames();
            let snapshot = TlsRetainedStateSnapshot::from_collector(&collector);
            assert!(
                frame_count >= METRIC_COUNT * 3,
                "round {round} emitted too few frames: {frame_count}"
            );

            if let Some(previous_frame_count) = previous_frame_count {
                assert_eq!(frame_count, previous_frame_count);
            }

            if round >= 2 {
                assert_eq!(
                    Some(snapshot),
                    previous_snapshot,
                    "retained TLS state should converge after warm-up"
                );
            }

            previous_frame_count = Some(frame_count);
            previous_snapshot = Some(snapshot);
        }
    }

    #[test]
    fn tls_reference_trait_impls_cover_regular_paths() {
        let collector = TLSCollector::new(TLSCollectorOptions {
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
            <&TLSCollector as DrainMetricCollectorTrait>::try_begin_drain(&collector_ref).unwrap();
        let lines = format_drained_lines(drain);
        assert_regular_reference_lines(&lines);
    }

    #[test]
    fn merge_local_aggregator_moves_values_and_removes_empty_entries() {
        let hasher = crate::DefaultMetricHasher::new();
        let resolved = resolve_histogram_configs(
            HistogramConfig::default(),
            HashMap::with_hasher(hasher.clone()),
            &hasher,
        );
        let mut local = LocalAggregatorHb::with_pool_count(&hasher, resolved.pool_count);
        let mut global = GlobalAggregatorHb::with_pool_count(&hasher, resolved.pool_count);
        let mut to_remove = Vec::new();

        insert_local_entries(&mut local, &resolved, &hasher);
        merge_local_aggregator_into_global_hashbrown(
            &mut local,
            &mut global,
            &resolved.pool_specs,
            &mut to_remove,
        );

        assert_eq!(global.count.len(), 1);
        assert_eq!(global.gauge.len(), 1);
        assert_eq!(global.histograms.len(), 1);
        assert_eq!(local.count.len(), 1);
        assert_eq!(local.gauge.len(), 1);
        assert_eq!(local.histograms.len(), 1);
        assert_eq!(local.pool_histograms[0].len(), 1);
        assert_eq!(local.count.iter().next().unwrap().1, 0);
        assert_eq!(local.gauge.iter().next().unwrap().1.count, 0);
        assert_eq!(local.gauge.iter().next().unwrap().1.sum, 0);
        assert!(local
            .histograms
            .iter()
            .next()
            .unwrap()
            .1
            .histogram
            .is_empty());

        merge_local_aggregator_into_global_hashbrown(
            &mut local,
            &mut global,
            &resolved.pool_specs,
            &mut to_remove,
        );

        assert_eq!(global.count.iter().next().unwrap().1, 5);
        let global_gauge = &global.gauge.iter().next().unwrap().1;
        assert_eq!(global_gauge.sum, 30);
        assert_eq!(global_gauge.count, 2);
        assert_eq!(
            global.histograms.iter().next().unwrap().1.histogram.len(),
            2
        );
        assert!(local.count.is_empty());
        assert!(local.gauge.is_empty());
        assert!(local.histograms.is_empty());
        assert_eq!(local.pool_histograms[0].len(), 2);
    }

    #[test]
    fn merge_local_count_saturates_at_i64_extremes() {
        let hasher = crate::DefaultMetricHasher::new();
        let resolved = resolve_histogram_configs(
            HistogramConfig::default(),
            HashMap::with_hasher(hasher.clone()),
            &hasher,
        );
        let mut local = LocalAggregatorHb::with_pool_count(&hasher, resolved.pool_count);
        let mut global = GlobalAggregatorHb::with_pool_count(&hasher, resolved.pool_count);
        let mut to_remove = Vec::new();

        // Both threads accumulated i64::MAX (and i64::MIN) on the same metric;
        // merging must clamp instead of wrapping.
        for (metric, value) in [("max", i64::MAX), ("min", i64::MIN)] {
            let tags = [RylvTag::from_static("a:1")];

            let local_lookup = build_lookup_key(RylvStr::from_static(metric), &tags, &hasher);
            local.count.insert_unique(
                local_lookup.hash,
                (local_lookup.into_key(), value),
                |(k, _)| k.hash,
            );

            let global_lookup = build_lookup_key(RylvStr::from_static(metric), &tags, &hasher);
            global.count.insert_unique(
                global_lookup.hash,
                (global_lookup.into_key(), value),
                |(k, _)| k.hash,
            );
        }

        merge_local_aggregator_into_global_hashbrown(
            &mut local,
            &mut global,
            &resolved.pool_specs,
            &mut to_remove,
        );

        let mut global_counts: Vec<(String, i64)> = global
            .count
            .iter()
            .map(|(key, value)| (key.metric.as_ref().to_string(), *value))
            .collect();
        global_counts.sort_unstable();
        assert_eq!(
            global_counts,
            vec![("max".to_string(), i64::MAX), ("min".to_string(), i64::MIN),]
        );
    }

    #[test]
    fn tls_gauge_last_emits_last_value_not_average() {
        let collector = TLSCollector::new(TLSCollectorOptions {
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
    fn tls_gauge_last_uses_record_order_across_threads() {
        let collector = Arc::new(TLSCollector::new(TLSCollectorOptions::default()));
        let (done_tx, done_rx) = mpsc::channel();
        let (first_tx, first_rx) = mpsc::channel();
        let (second_tx, second_rx) = mpsc::channel();

        let first_collector = Arc::clone(&collector);
        let first_done = done_tx.clone();
        let first = std::thread::spawn(move || {
            while let Ok(value) = first_rx.recv() {
                first_collector.gauge(RylvStr::from_static("latest"), value, &mut []);
                first_done.send(()).unwrap();
            }
        });
        let second_collector = Arc::clone(&collector);
        let second = std::thread::spawn(move || {
            while let Ok(value) = second_rx.recv() {
                second_collector.gauge(RylvStr::from_static("latest"), value, &mut []);
                done_tx.send(()).unwrap();
            }
        });

        first_tx.send(2).unwrap();
        done_rx.recv().unwrap();
        second_tx.send(1).unwrap();
        done_rx.recv().unwrap();
        assert_eq!(drain_metrics_now(&collector), vec!["latest:1|g\n"]);

        second_tx.send(2).unwrap();
        done_rx.recv().unwrap();
        first_tx.send(1).unwrap();
        done_rx.recv().unwrap();
        assert_eq!(drain_metrics_now(&collector), vec!["latest:1|g\n"]);

        drop(first_tx);
        drop(second_tx);
        first.join().unwrap();
        second.join().unwrap();
    }

    #[test]
    fn tls_histogram_mean_and_percentiles_stay_within_observed_values() {
        let collector = TLSCollector::new(TLSCollectorOptions {
            default_histogram_config: HistogramConfig::default()
                .with_bounds(1, 2_000_000)
                .unwrap(),
            ..Default::default()
        });
        collector
            .histogram(RylvStr::from_static("sample"), 1_000_001, &mut [])
            .unwrap();
        collector
            .timing(RylvStr::from_static("duration"), 1_000_001, &mut [])
            .unwrap();

        let lines = drain_metrics_now(&collector);
        for name in ["sample", "duration"] {
            for suffix in ["avg", "95percentile", "99percentile", "max"] {
                assert!(lines.contains(&format!("{name}.{suffix}:1000001|g\n")));
            }
        }
    }

    #[test]
    fn tls_local_histogram_pool_is_bounded() {
        let mut pools = vec![Vec::new()];
        for _ in 0..=MAX_RECYCLED_LOCAL_HISTOGRAMS_PER_POOL {
            let histogram = super::new_histogram_wrapper(
                0,
                crate::SigFig::THREE,
                Bounds::default(),
                Arc::from([0.95_f64]),
                HistogramBaseMetrics::ALL,
            )
            .unwrap();
            recycle_local_histogram(&mut pools, histogram);
        }
        assert_eq!(pools[0].len(), MAX_RECYCLED_LOCAL_HISTOGRAMS_PER_POOL);
    }

    #[test]
    fn tls_gauge_last_without_tags() {
        let collector = TLSCollector::new(TLSCollectorOptions::default());

        collector.gauge(RylvStr::from_static("cpu.usage"), 73, &mut []);

        let lines = drain_metrics_now(&collector);
        assert_eq!(lines, vec!["cpu.usage:73|g\n".to_string()]);
    }

    #[test]
    fn tls_gauge_last_sorted_and_prepared() {
        let collector = TLSCollector::new(TLSCollectorOptions {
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
    fn tls_gauge_last_and_gauge_avg_are_independent() {
        let collector = TLSCollector::new(TLSCollectorOptions::default());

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
        assert_eq!(lines.len(), 2);
        assert!(lines.contains(&"load:15|g|#a:1\n".to_string()));
        assert!(lines.contains(&"load:20|g|#a:1\n".to_string()));
    }

    #[test]
    fn merge_local_aggregator_reuses_global_histogram_pool() {
        let hasher = crate::DefaultMetricHasher::new();
        let resolved = resolve_histogram_configs(
            HistogramConfig::default(),
            HashMap::with_hasher(hasher.clone()),
            &hasher,
        );
        let mut local = LocalAggregatorHb::with_pool_count(&hasher, resolved.pool_count);
        let mut global = GlobalAggregatorHb::with_pool_count(&hasher, resolved.pool_count);
        let mut to_remove = Vec::new();

        let pooled_histogram = get_histogram_from_pool_config(
            &mut global.pool_histograms,
            &resolved.default_histogram_config,
        )
        .unwrap();
        global.pool_histograms[resolved.default_histogram_config.pool_id()].push(pooled_histogram);

        let hist_key = build_lookup_key(
            RylvStr::from_static("latency_from_global_pool"),
            &[RylvTag::from_static("a:1")],
            &hasher,
        )
        .into_key_with_id(20);
        let mut histogram = get_histogram_from_pool_config(
            &mut local.pool_histograms,
            &resolved.default_histogram_config,
        )
        .unwrap();
        histogram.record(42).unwrap();
        local
            .histograms
            .entry(
                hist_key.hash,
                |(key, _)| key == &hist_key,
                |(key, _)| key.hash,
            )
            .insert((hist_key, histogram));

        let local_pooled_histogram = get_histogram_from_pool_config(
            &mut local.pool_histograms,
            &resolved.default_histogram_config,
        )
        .unwrap();
        local.pool_histograms[resolved.default_histogram_config.pool_id()]
            .push(local_pooled_histogram);

        assert_eq!(
            local.pool_histograms[resolved.default_histogram_config.pool_id()].len(),
            1
        );
        assert_eq!(
            global.pool_histograms[resolved.default_histogram_config.pool_id()].len(),
            1
        );

        merge_local_aggregator_into_global_hashbrown(
            &mut local,
            &mut global,
            &resolved.pool_specs,
            &mut to_remove,
        );

        assert_eq!(global.histograms.len(), 1);
        assert!(global.pool_histograms[resolved.default_histogram_config.pool_id()].is_empty());
        assert_eq!(
            local.pool_histograms[resolved.default_histogram_config.pool_id()].len(),
            1
        );
        assert!(local
            .histograms
            .iter()
            .next()
            .unwrap()
            .1
            .histogram
            .is_empty());
    }

    #[test]
    fn tls_drain_caps_recycled_global_histogram_and_timing_pools() {
        for timing in [false, true] {
            let hasher = crate::DefaultMetricHasher::new();
            let resolved = resolve_histogram_configs(
                HistogramConfig::default(),
                HashMap::with_hasher(hasher.clone()),
                &hasher,
            );
            let collector = TLSCollector::new(TLSCollectorOptions::default());
            let mut global = GlobalAggregatorHb::with_pool_count(&hasher, resolved.pool_count);
            let cap = MAX_RECYCLED_GLOBAL_HISTOGRAMS_PER_POOL.unwrap();

            for id in 0..=cap {
                let metric = format!("empty_latency_{id}");
                let key = build_lookup_key(
                    RylvStr::from(metric.as_str()),
                    &[RylvTag::from_static("a:1")],
                    &hasher,
                )
                .into_key_with_id(id as u64);
                let histogram = get_histogram_from_pool_config(
                    &mut global.pool_histograms,
                    &resolved.default_histogram_config,
                )
                .unwrap();
                let table = if timing {
                    &mut global.timings
                } else {
                    &mut global.histograms
                };
                table
                    .entry(key.hash, |(existing, _)| existing == &key, |(k, _)| k.hash)
                    .insert((key, histogram));
            }

            {
                let mut drain = TLSDrain::new(&collector, global);
                assert!(drain.frames().next().is_none());
            }

            let recycled = collector.recycled_global_aggregators.lock().pop().unwrap();
            assert_eq!(
                recycled.pool_histograms[resolved.default_histogram_config.pool_id()].len(),
                cap
            );
        }
    }

    #[test]
    fn tls_merge_gauge_last_local_into_global() {
        let hasher = crate::DefaultMetricHasher::new();
        let resolved = resolve_histogram_configs(
            HistogramConfig::default(),
            HashMap::with_hasher(hasher.clone()),
            &hasher,
        );
        let mut local = LocalAggregatorHb::with_pool_count(&hasher, resolved.pool_count);
        let mut global = GlobalAggregatorHb::with_pool_count(&hasher, resolved.pool_count);
        let mut to_remove = Vec::new();

        let tags = [RylvTag::from_static("a:1")];
        let lookup = build_lookup_key(RylvStr::from_static("temp"), &tags, &hasher);
        local.gauge_last.insert_unique(
            lookup.hash,
            (
                lookup.into_key(),
                Some(GaugeLastState {
                    sequence: 7,
                    value: 42,
                }),
            ),
            |(k, _)| k.hash,
        );

        merge_local_aggregator_into_global_hashbrown(
            &mut local,
            &mut global,
            &resolved.pool_specs,
            &mut to_remove,
        );

        let global_val = &global.gauge_last.iter().next().unwrap().1;
        assert_eq!(
            *global_val,
            Some(GaugeLastState {
                sequence: 7,
                value: 42,
            })
        );
        // local should be reset to None
        assert!(local.gauge_last.is_empty() || local.gauge_last.iter().next().unwrap().1.is_none());
    }

    #[test]
    fn tls_timing_emits_gauge_metric_kind() {
        let collector = TLSCollector::new(TLSCollectorOptions {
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
    fn tls_timing_without_tags() {
        let collector = TLSCollector::new(TLSCollectorOptions::default());

        let _ = collector.timing(RylvStr::from_static("db.query"), 42, &mut []);

        let lines = drain_metrics_now(&collector);
        assert!(lines.contains(&"db.query.count:1|c\n".to_string()));
        assert!(lines.contains(&"db.query.min:42|g\n".to_string()));
        assert!(lines.contains(&"db.query.max:42|g\n".to_string()));
    }

    #[test]
    fn tls_timing_sorted_and_prepared() {
        let collector = TLSCollector::new(TLSCollectorOptions {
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
    fn tls_timing_and_histogram_are_independent() {
        let collector = TLSCollector::new(TLSCollectorOptions::default());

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
        assert!(lines.contains(&"latency.min:100|g|#a:1\n".to_string()));
        assert!(lines.contains(&"latency.min:200|g|#a:1\n".to_string()));
    }

    #[test]
    fn tls_reference_timing_trait_impls_cover_regular_paths() {
        let collector = TLSCollector::new(TLSCollectorOptions {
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
            <&TLSCollector as DrainMetricCollectorTrait>::try_begin_drain(&collector_ref).unwrap();
        let lines = format_drained_lines(drain);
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

    #[test]
    fn tls_timing_collector_drains_sorted_and_prepared_metrics() {
        let collector = TLSCollector::new(TLSCollectorOptions {
            stats_prefix: "tls.".to_string(),
            ..Default::default()
        });

        let sorted = collector
            .prepare_sorted_tags([RylvTag::from_static("b:2"), RylvTag::from_static("a:1")]);
        let prepared = collector.prepare_metric(RylvStr::from_static("duration"), sorted.clone());

        let _ = collector.timing_sorted(RylvStr::from_static("duration"), 40, &sorted);
        let _ = collector.timing_prepared(&prepared, 60);

        assert_eq!(
            drain_metrics_now(&collector),
            vec![
                "tls.duration.95percentile:60|g|#a:1,b:2\n".to_string(),
                "tls.duration.99percentile:60|g|#a:1,b:2\n".to_string(),
                "tls.duration.avg:50|g|#a:1,b:2\n".to_string(),
                "tls.duration.count:2|c|#a:1,b:2\n".to_string(),
                "tls.duration.max:60|g|#a:1,b:2\n".to_string(),
                "tls.duration.min:40|g|#a:1,b:2\n".to_string(),
            ]
        );
        assert_eq!(drain_metrics_now(&collector), Vec::<String>::new());
    }

    #[test]
    fn tls_merge_timing_local_into_global() {
        let hasher = crate::DefaultMetricHasher::new();
        let resolved = resolve_histogram_configs(
            HistogramConfig::default(),
            HashMap::with_hasher(hasher.clone()),
            &hasher,
        );
        let mut local = LocalAggregatorHb::with_pool_count(&hasher, resolved.pool_count);
        let mut global = GlobalAggregatorHb::with_pool_count(&hasher, resolved.pool_count);
        let mut to_remove = Vec::new();

        let timing_key = build_lookup_key(
            RylvStr::from_static("duration"),
            &[RylvTag::from_static("a:1")],
            &hasher,
        )
        .into_key_with_id(20);
        let mut timing_hist = get_histogram_from_pool_config(
            &mut local.pool_histograms,
            &resolved.default_histogram_config,
        )
        .unwrap();
        timing_hist.record(100).unwrap();
        timing_hist.record(200).unwrap();
        local
            .timings
            .entry(
                timing_key.hash,
                |(key, _)| key == &timing_key,
                |(key, _)| key.hash,
            )
            .insert((timing_key, timing_hist));

        merge_local_aggregator_into_global_hashbrown(
            &mut local,
            &mut global,
            &resolved.pool_specs,
            &mut to_remove,
        );

        assert_eq!(global.timings.len(), 1);
        let global_hist = &global.timings.iter().next().unwrap().1;
        assert_eq!(global_hist.histogram.len(), 2);
        assert_eq!(global_hist.min, 100);
        assert_eq!(global_hist.max, 200);
    }

    #[test]
    fn tls_histogram_and_timing_share_pool_and_recycle_wrappers() {
        let hasher = crate::DefaultMetricHasher::new();
        let resolved = resolve_histogram_configs(
            HistogramConfig::default(),
            HashMap::with_hasher(hasher.clone()),
            &hasher,
        );
        let pool_id = resolved.default_histogram_config.pool_id();

        // Manually seed the shared pool with a wrapper (simulates a recycled histogram wrapper).
        let mut pool = vec![Vec::new(); resolved.pool_count];
        let seeded =
            get_histogram_from_pool_config(&mut pool, &resolved.default_histogram_config).unwrap();
        pool[pool_id].push(seeded);
        assert_eq!(pool[pool_id].len(), 1);

        // A timing allocation should consume that wrapper from the shared pool.
        let mut timing_hist =
            get_histogram_from_pool_config(&mut pool, &resolved.default_histogram_config).unwrap();
        timing_hist.record(100).unwrap();
        assert!(pool[pool_id].is_empty());

        // Return it to pool (simulates drain recycling).
        pool[pool_id].push(timing_hist);

        // A histogram allocation should reuse the wrapper that was last used by timing.
        let hist =
            get_histogram_from_pool_config(&mut pool, &resolved.default_histogram_config).unwrap();
        assert!(pool[pool_id].is_empty());
        assert_eq!(hist.pool_id, pool_id);
    }

    #[test]
    fn tls_histogram_over_max_error_recycles_wrapper_instead_of_inserting() {
        let collector = TLSCollector::new(TLSCollectorOptions {
            default_histogram_config: HistogramConfig::new(crate::SigFig::ONE, Vec::new())
                .unwrap()
                .with_bounds(1, 100)
                .unwrap(),
            ..Default::default()
        });
        let pool_id = collector.default_histogram_config.pool_id();

        // A value above the configured maximum is rejected on a metric the
        // thread-local table has never seen: the freshly allocated wrapper
        // stays empty, so it goes back to the pool instead of being inserted
        // into the table.
        assert!(collector
            .histogram(RylvStr::from_static("h"), 200, &mut [])
            .is_err());

        let buffer = collector.get_or_create_thread_local_aggregator();
        let mut aggregator = buffer.lock();
        let split = aggregator.split_borrow();
        assert!(
            split.histograms.is_empty(),
            "the rejected record must not leave a table entry behind"
        );
        assert_eq!(
            split.pool_histograms[pool_id].len(),
            1,
            "the empty wrapper must be recycled into its pool"
        );
        drop(aggregator);

        // The pool wrapper is still usable for an in-range value.
        assert!(collector
            .histogram(RylvStr::from_static("h"), 50, &mut [])
            .is_ok());
        let lines = drain_metrics_now(&collector);
        assert!(lines.contains(&"h.count:1|c\n".to_string()), "{lines:?}");
        assert!(lines.contains(&"h.min:50|g\n".to_string()), "{lines:?}");
        assert!(lines.contains(&"h.max:50|g\n".to_string()), "{lines:?}");
        assert!(
            !lines.iter().any(|line| line.contains(":200")),
            "the rejected value must not appear in the drain: {lines:?}"
        );
    }

    #[test]
    fn tls_ref_covers_all_sorted_prepared_and_unsorted_paths() {
        let collector = TLSCollector::new(TLSCollectorOptions {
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

    #[test]
    fn tls_compound_tags_through_collector() {
        let collector = TLSCollector::new(TLSCollectorOptions::default());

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
}
