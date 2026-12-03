use super::{AggregatorEntryKey, HistogramWrapper};
use crate::dogstats::collector::{GaugeLastState, GaugeState};
use crate::dogstats::histogram_config::ResolvedHistogramConfig;
use crate::DefaultMetricHasher;
use crossbeam::queue::ArrayQueue;
use dashmap::DashMap;
use hdrhistogram::Histogram;
use std::hash::{BuildHasher, Hash, Hasher};
use std::sync::atomic::AtomicI64;

impl<S: BuildHasher + Clone> Hash for AggregatorEntryKey<S> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        // The collector uses the precomputed hash for raw DashMap lookups.
        // Normal map APIs can still call this trait (for example in benchmarks).
        self.hash.hash(state);
    }
}

pub struct Aggregator<S = DefaultMetricHasher>
where
    S: BuildHasher + Clone,
{
    pub histograms: DashMap<AggregatorEntryKey<S>, HistogramWrapper, S>,
    pub timings: DashMap<AggregatorEntryKey<S>, HistogramWrapper, S>,
    pub count: DashMap<AggregatorEntryKey<S>, AtomicI64, S>,
    pub gauge: DashMap<AggregatorEntryKey<S>, GaugeState, S>,
    pub gauge_last: DashMap<AggregatorEntryKey<S>, GaugeLastState, S>,
    pub pool_histograms: Vec<ArrayQueue<HistogramWrapper>>,
    max_recycled_histograms_per_pool: usize,
}

impl<S> Aggregator<S>
where
    S: BuildHasher + Clone,
{
    pub(crate) fn with_hasher_builder(
        hasher_builder: &S,
        pool_count: usize,
        max_recycled_histograms_per_pool: usize,
    ) -> Self {
        Self {
            histograms: DashMap::with_hasher(hasher_builder.clone()),
            timings: DashMap::with_hasher(hasher_builder.clone()),
            count: DashMap::with_hasher(hasher_builder.clone()),
            gauge: DashMap::with_hasher(hasher_builder.clone()),
            gauge_last: DashMap::with_hasher(hasher_builder.clone()),
            pool_histograms: (0..pool_count)
                .map(|_| ArrayQueue::new(max_recycled_histograms_per_pool.max(1)))
                .collect(),
            max_recycled_histograms_per_pool,
        }
    }

    pub(crate) fn recycle_histogram(&self, histogram: HistogramWrapper) {
        if self.max_recycled_histograms_per_pool > 0 {
            let _ = self.pool_histograms[histogram.pool_id].push(histogram);
        }
    }

    pub(crate) fn get_histogram(
        &self,
        pool_id: usize,
        config: &ResolvedHistogramConfig,
    ) -> Option<HistogramWrapper> {
        debug_assert!(pool_id < self.pool_histograms.len());
        // SAFETY: pool_id is produced by `resolve_histogram_configs` which assigns
        // sequential IDs matching `pool_histograms.len()`.
        if let Some(mut h) = unsafe { self.pool_histograms.get_unchecked(pool_id) }.pop() {
            h.percentiles = config.percentiles().clone();
            h.emit_base_metrics = config.emit_base_metrics();
            return Some(h);
        }

        let bounds = config.bounds();
        if let Ok(histo) =
            Histogram::new_with_bounds(bounds.min(), bounds.max(), config.sig_fig().value())
        {
            return Some(HistogramWrapper {
                pool_id,
                histogram: histo,
                min: u64::MAX,
                max: u64::MIN,
                sum: 0,
                percentiles: config.percentiles().clone(),
                emit_base_metrics: config.emit_base_metrics(),
            });
        }

        None
    }
}

#[cfg(test)]
mod tests {
    use super::Aggregator;
    use crate::dogstats::aggregator::{AggregatorEntryKey, HistogramWrapper};
    use crate::dogstats::histogram_config::HistogramBaseMetrics;
    use crate::dogstats::histogram_config::{HistogramConfig, ResolvedHistogramConfig};
    use crate::{HistogramBaseMetric, RylvStr, RylvTag, SigFig, SortedTags};
    use hdrhistogram::Histogram;
    use std::sync::atomic::{AtomicI64, Ordering};
    use std::sync::Arc;

    type TestHasher = std::hash::RandomState;

    #[test]
    fn with_hasher_builder_creates_requested_pool_count() {
        let aggregator = Aggregator::<TestHasher>::with_hasher_builder(&TestHasher::new(), 3, 100);

        assert_eq!(aggregator.pool_histograms.len(), 3);
        assert!(aggregator.histograms.is_empty());
        assert!(aggregator.timings.is_empty());
        assert!(aggregator.count.is_empty());
        assert!(aggregator.gauge.is_empty());
        assert!(aggregator.gauge_last.is_empty());
    }

    #[test]
    fn get_histogram_creates_new_wrapper_when_pool_is_empty() {
        let aggregator = Aggregator::<TestHasher>::with_hasher_builder(&TestHasher::new(), 1, 100);
        let config = ResolvedHistogramConfig::from_config(HistogramConfig::default(), 0);

        let wrapper = aggregator.get_histogram(0, &config).unwrap();

        assert_eq!(wrapper.pool_id, 0);
        assert_eq!(wrapper.min, u64::MAX);
        assert_eq!(wrapper.max, u64::MIN);
        assert_eq!(wrapper.percentiles.as_ref(), &[0.95, 0.99]);
    }

    #[test]
    fn get_histogram_reuses_pool_entry_and_refreshes_metadata() {
        let aggregator = Aggregator::<TestHasher>::with_hasher_builder(&TestHasher::new(), 1, 100);
        let config = ResolvedHistogramConfig::from_config(
            HistogramConfig::new(SigFig::default(), vec![0.5])
                .unwrap()
                .with_base_metrics([
                    HistogramBaseMetric::Min,
                    HistogramBaseMetric::Avg,
                    HistogramBaseMetric::Max,
                ]),
            0,
        );

        aggregator.recycle_histogram(HistogramWrapper {
            pool_id: 0,
            min: 1,
            max: 2,
            sum: 3,
            histogram: Histogram::new_with_bounds(1, 1_000_000, 3).unwrap(),
            percentiles: Arc::from([0.95_f64, 0.99_f64]),
            emit_base_metrics: HistogramBaseMetrics::ALL,
        });

        let wrapper = aggregator.get_histogram(0, &config).unwrap();

        assert_eq!(wrapper.pool_id, 0);
        assert_eq!(wrapper.percentiles.as_ref(), &[0.5]);
        assert_eq!(wrapper.emit_base_metrics, config.emit_base_metrics());
    }

    #[test]
    fn recycled_histogram_pool_respects_configured_capacity() {
        let aggregator = Aggregator::<TestHasher>::with_hasher_builder(&TestHasher::new(), 1, 2);
        let wrapper = HistogramWrapper {
            pool_id: 0,
            min: u64::MAX,
            max: u64::MIN,
            sum: 0,
            histogram: Histogram::new_with_bounds(1, 10, 1).unwrap(),
            percentiles: Arc::from([]),
            emit_base_metrics: HistogramBaseMetrics::ALL,
        };

        for _ in 0..3 {
            aggregator.recycle_histogram(wrapper.clone());
        }
        assert_eq!(aggregator.pool_histograms[0].len(), 2);

        let disabled = Aggregator::<TestHasher>::with_hasher_builder(&TestHasher::new(), 1, 0);
        disabled.recycle_histogram(wrapper);
        assert_eq!(disabled.pool_histograms[0].len(), 0);
    }

    #[test]
    fn normal_dashmap_api_can_hash_aggregator_keys() {
        let hasher = TestHasher::new();
        let aggregator = Aggregator::<TestHasher>::with_hasher_builder(&hasher, 0, 100);
        let key = AggregatorEntryKey {
            metric: RylvStr::from_static("metric"),
            tags: SortedTags::new([RylvTag::from_static("env:test")], &hasher),
            hash: 17,
            fingerprint: 1,
            id: 1,
        };

        aggregator.count.insert(key.clone(), AtomicI64::new(7));

        assert_eq!(
            aggregator.count.get(&key).unwrap().load(Ordering::Relaxed),
            7
        );
    }
}
