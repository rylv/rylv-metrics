#![no_main]

use libfuzzer_sys::fuzz_target;
use rylv_metrics::{
    HistogramConfig, MetricCollector, MetricCollectorOptions, MetricCollectorTrait, RylvStr, RylvTag,
    SharedCollector, SharedCollectorOptions, StatsWriterType,
};
use std::time::Duration;

// Fuzz target focusing on numeric edge cases
fuzz_target!(|data: &[u8]| {
    if data.len() < 16 {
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

    // Extract two raw 64-bit values from the fuzz input. Counters and gauges
    // take `i64` (bit-cast keeps negative-value coverage); histograms keep the
    // unsigned domain and reject over-max values themselves.
    let raw1 = u64::from_le_bytes([
        data[0], data[1], data[2], data[3], data[4], data[5], data[6], data[7],
    ]);
    let raw2 = u64::from_le_bytes([
        data[8], data[9], data[10], data[11], data[12], data[13], data[14], data[15],
    ]);
    let value1 = i64::from_le_bytes(raw1.to_le_bytes());
    let value2 = i64::from_le_bytes(raw2.to_le_bytes());

    let tags = vec!["fuzz:test".to_string()];
    let mut tag_refs: Vec<RylvTag<'_>> = tags.iter().map(|t| RylvTag::from(t.as_str())).collect();

    // Test with potentially extreme values
    collector.count_add(RylvStr::from_static("fuzz.counter"), value1, &mut tag_refs);
    collector.gauge_avg(RylvStr::from_static("fuzz.gauge"), value2, &mut tag_refs);
    let _ = collector.histogram(
        RylvStr::from_static("fuzz.histogram"),
        raw1,
        &mut tag_refs,
    );

    // Test common edge cases
    collector.count_add(RylvStr::from_static("fuzz.zero"), 0, &mut tag_refs);
    collector.count_add(RylvStr::from_static("fuzz.max"), i64::MAX, &mut tag_refs);
    collector.count_add(RylvStr::from_static("fuzz.min"), i64::MIN, &mut tag_refs);
    collector.gauge_avg(RylvStr::from_static("fuzz.one"), 1, &mut tag_refs);
    let _ = collector.histogram(
        RylvStr::from_static("fuzz.edge"),
        u64::MAX / 2,
        &mut tag_refs,
    );

    // Test rapid updates to the same metric (aggregation stress test)
    for _ in 0..100 {
        collector.count_add(RylvStr::from_static("fuzz.rapid"), value1, &mut tag_refs);
    }

    drop(collector);
});
