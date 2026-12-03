#![no_main]

use libfuzzer_sys::fuzz_target;
use rylv_metrics::{
    HistogramConfig, MetricCollector, MetricCollectorOptions, MetricCollectorTrait, RylvStr,
    RylvTag, SharedCollector, SharedCollectorOptions, StatsWriterType,
};
use std::time::Duration;

// Fuzz target focusing on edge cases in metric names
fuzz_target!(|data: &[u8]| {
    if data.is_empty() {
        return;
    }

    let options = MetricCollectorOptions {
        max_udp_packet_size: 1024,
        max_udp_batch_size: 100,
        flush_interval: Duration::from_millis(100),
        writer_type: StatsWriterType::Simple,
    };
    let inner_options = SharedCollectorOptions {
        stats_prefix: String::new(),
        histogram_configs: std::collections::HashMap::new(),
        default_histogram_config: HistogramConfig::default(),
        hasher_builder: std::hash::RandomState::new(),
        max_recycled_histograms_per_pool: 100,
    };

    let bind_addr = "0.0.0.0:0".parse().unwrap();
    let datadog_addr = "127.0.0.1:9999".parse().unwrap();
    let inner = SharedCollector::new(inner_options);
    let Ok(collector) = MetricCollector::new(bind_addr, datadog_addr, options, inner) else {
        return;
    };

    // Convert bytes to string (testing various encodings)
    let metric_name = String::from_utf8_lossy(data);

    // Test with empty tags
    let mut empty_tags: [RylvTag<'static>; 0] = [];
    let metric = RylvStr::from(metric_name.as_ref());

    // Try all operations with this potentially malformed metric name
    collector.count(metric.clone(), &mut empty_tags);
    collector.count_add(metric.clone(), 42, &mut empty_tags);
    collector.gauge_avg(metric.clone(), 100, &mut empty_tags);
    let _ = collector.histogram(metric, 250, &mut empty_tags);

    drop(collector);
});
