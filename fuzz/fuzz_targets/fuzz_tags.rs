#![no_main]

use libfuzzer_sys::fuzz_target;
use rylv_metrics::{
    HistogramConfig, MetricCollector, MetricCollectorOptions, MetricCollectorTrait, RylvStr, RylvTag,
    SharedCollector, SharedCollectorOptions, StatsWriterType,
};
use std::time::Duration;

// Fuzz target focusing on edge cases in tags
fuzz_target!(|data: &[u8]| {
    if data.is_empty() {
        return;
    }

    let options = MetricCollectorOptions {
        max_udp_packet_size: 2048,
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

    // Split the data into chunks to create multiple tags
    let mut tags: Vec<String> = Vec::new();
    let mut start = 0;
    let chunk_size = if data.len() > 10 { data.len() / 10 } else { 1 };

    for _ in 0..10 {
        if start >= data.len() {
            break;
        }
        let end = std::cmp::min(start + chunk_size, data.len());
        let tag = String::from_utf8_lossy(&data[start..end]).to_string();
        if !tag.is_empty() {
            tags.push(tag);
        }
        start = end;
    }

    // Test with various tag combinations
    let mut tag_refs: Vec<RylvTag<'_>> = tags.iter().map(|t| RylvTag::from(t.as_str())).collect();
    collector.count(RylvStr::from_static("fuzz.metric"), &mut tag_refs);
    collector.gauge_avg(RylvStr::from_static("fuzz.gauge"), 42, &mut tag_refs);
    let _ = collector.histogram(RylvStr::from_static("fuzz.histogram"), 100, &mut tag_refs);

    drop(collector);
});
