use std::{
    hash::BuildHasher,
    net::SocketAddr,
    sync::Arc,
    thread::{Builder, JoinHandle},
    time::Duration,
};

use crate::MetricsError;
use crate::{
    dogstats::writer::StatsWriterHolder, MetricCollectorTrait, PreparedMetric, RylvStr, RylvTag,
    RylvTags, SortedTags,
};

#[cfg(feature = "custom_writer")]
use crate::StatsWriterTrait;

use super::collector::DrainMetricCollectorTrait;
use super::job::initialize_job;
use super::writer::UdpSocketWriter;
use crate::MetricResult;
use crossbeam::channel::{unbounded, Sender};
#[cfg(target_os = "linux")]
use rustix::net::SocketAddrAny;
use std::net::UdpSocket;
use tracing::error;

/// Specifies the UDP writer backend to use for sending metrics.
///
/// Different backends offer varying performance characteristics depending
/// on the platform.
pub enum StatsWriterType {
    /// Uses `sendmmsg` for batch UDP writes. Linux only.
    #[cfg(target_os = "linux")]
    LinuxBatch,
    /// Standard UDP writer using individual `send_to` calls. Works on all platforms.
    Simple,
    /// Uses `sendmsg_x` for batch UDP writes. macOS only.
    #[cfg(target_vendor = "apple")]
    AppleBatch,
    /// User-provided writer implementation.
    #[cfg(feature = "custom_writer")]
    Custom(Box<dyn StatsWriterTrait + Send + Sync + 'static>),
}

impl std::fmt::Debug for StatsWriterType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            #[cfg(target_os = "linux")]
            Self::LinuxBatch => write!(f, "LinuxBatch"),
            Self::Simple => write!(f, "Simple"),
            #[cfg(target_vendor = "apple")]
            Self::AppleBatch => write!(f, "AppleBatch"),
            #[cfg(feature = "custom_writer")]
            Self::Custom(_) => write!(f, "Custom(...)"),
        }
    }
}

/// The default writer type (Simple) that works on all platforms.
pub const DEFAULT_STATS_WRITER_TYPE: StatsWriterType = StatsWriterType::Simple;

/// Configuration options for the metric collector.
///
/// Controls UDP packet sizes, flush intervals, and writer backend selection.
#[derive(Debug)]
pub struct MetricCollectorOptions {
    /// Maximum size of a single UDP packet in bytes. Recommended: 1432 for safe MTU.
    pub max_udp_packet_size: u16,
    /// Maximum number of messages to batch in a single `sendmmsg`/`sendmsg_x` call.
    pub max_udp_batch_size: u32,
    /// How often to flush aggregated metrics to the server.
    pub flush_interval: Duration,
    /// The UDP writer backend to use.
    pub writer_type: StatsWriterType,
}

impl Default for MetricCollectorOptions {
    fn default() -> Self {
        Self {
            max_udp_packet_size: 1432,
            max_udp_batch_size: 10,
            flush_interval: Duration::from_secs(2),
            writer_type: DEFAULT_STATS_WRITER_TYPE,
        }
    }
}
/// UDP-backed collector that composes an inner drainable metric collector with
/// a background flush/runtime layer.
///
/// Construction validates UDP startup synchronously, so socket bind/setup
/// failures are returned from [`MetricCollector::new`] immediately.
///
/// Delivery remains best-effort:
/// - individual send failures are logged by the worker thread
/// - drop waits for the worker to finish a final drain attempt
/// - worker failures are logged on drop but are not returned to the caller
pub struct MetricCollector<MC>
where
    MC: DrainMetricCollectorTrait + Send + Sync + 'static,
    MC::Hasher: BuildHasher + Clone + Send + Sync + 'static,
{
    inner: Arc<MC>,
    sender: Option<Sender<()>>,
    job_handle: Option<JoinHandle<MetricResult<()>>>,
}

impl<MC> MetricCollector<MC>
where
    MC: DrainMetricCollectorTrait + Send + Sync + 'static,
    MC::Hasher: BuildHasher + Clone + Send + Sync + 'static,
{
    /// Builds a UDP collector around an existing drainable inner collector.
    ///
    /// # Errors
    /// Returns an error if the UDP socket cannot be created or the runtime
    /// worker cannot be started successfully.
    #[cold]
    pub fn new(
        bind_addr: SocketAddr,
        dst_addr: SocketAddr,
        options: MetricCollectorOptions,
        inner: MC,
    ) -> MetricResult<Self> {
        if options.flush_interval.is_zero() {
            return Err(MetricsError::Custom(
                "flush_interval must be greater than zero".to_string(),
            ));
        }
        if options.max_udp_packet_size == 0 {
            return Err(MetricsError::Custom(
                "max_udp_packet_size must be greater than zero".to_string(),
            ));
        }
        if options.max_udp_batch_size == 0 {
            return Err(MetricsError::Custom(
                "max_udp_batch_size must be greater than zero".to_string(),
            ));
        }
        if bind_addr.is_ipv4() != dst_addr.is_ipv4() {
            return Err(MetricsError::Custom(
                "bind and destination addresses must use the same IP family".to_string(),
            ));
        }
        #[cfg(target_vendor = "apple")]
        if dst_addr.is_ipv6() && matches!(&options.writer_type, StatsWriterType::AppleBatch) {
            return Err(MetricsError::Custom(
                "AppleBatch does not support IPv6 destinations".to_string(),
            ));
        }

        let flush_interval = options.flush_interval;
        let writer = UdpSocketWriter {
            sock: UdpSocket::bind(bind_addr)?,
            destination_addr: dst_addr,
            #[cfg(target_os = "linux")]
            destination: SocketAddrAny::from(dst_addr),
        };
        let writer_type = options.writer_type;
        let max_udp_packet_size = options.max_udp_packet_size;
        let max_udp_batch_size = options.max_udp_batch_size;
        let inner = Arc::new(inner);
        let (sender, receiver) = unbounded::<()>();
        let runtime_inner = Arc::clone(&inner);
        let job_handle = Builder::new()
            .name("rylv-metrics-flush".to_string())
            .spawn(move || {
                let holder = StatsWriterHolder::new(
                    writer,
                    writer_type,
                    max_udp_packet_size,
                    max_udp_batch_size,
                );

                initialize_job(flush_interval, &receiver, runtime_inner, holder)
            })?;
        Ok(Self {
            inner,
            sender: Some(sender),
            job_handle: Some(job_handle),
        })
    }
}

impl<MC> Drop for MetricCollector<MC>
where
    MC: DrainMetricCollectorTrait + Send + Sync + 'static,
    MC::Hasher: BuildHasher + Clone + Send + Sync + 'static,
{
    #[cold]
    fn drop(&mut self) {
        drop(self.sender.take());

        if let Some(handle) = self.job_handle.take() {
            match handle.join() {
                Ok(Ok(())) => {}
                Ok(Err(err)) => error!("metric collector worker exited with error: {err}"),
                Err(_) => error!("metric collector worker panicked during shutdown"),
            }
        }
    }
}

impl<MC> MetricCollectorTrait for MetricCollector<MC>
where
    MC: DrainMetricCollectorTrait + Send + Sync + 'static,
    MC::Hasher: BuildHasher + Clone + Send + Sync + 'static,
{
    type Hasher = MC::Hasher;

    #[inline]
    fn histogram_typed<T: RylvTags + ?Sized>(
        &self,
        metric: RylvStr<'_>,
        value: u64,
        tags: &T,
    ) -> MetricResult<()> {
        self.inner.histogram_typed(metric, value, tags)
    }

    #[inline]
    fn timing_typed<T: RylvTags + ?Sized>(
        &self,
        metric: RylvStr<'_>,
        value: u64,
        tags: &T,
    ) -> MetricResult<()> {
        self.inner.timing_typed(metric, value, tags)
    }

    #[inline]
    fn count_add_typed<T: RylvTags + ?Sized>(&self, metric: RylvStr<'_>, value: i64, tags: &T) {
        self.inner.count_add_typed(metric, value, tags);
    }

    #[inline]
    fn gauge_avg_typed<T: RylvTags + ?Sized>(&self, metric: RylvStr<'_>, value: i64, tags: &T) {
        self.inner.gauge_avg_typed(metric, value, tags);
    }

    #[inline]
    fn gauge_typed<T: RylvTags + ?Sized>(&self, metric: RylvStr<'_>, value: i64, tags: &T) {
        self.inner.gauge_typed(metric, value, tags);
    }

    #[inline]
    fn count_typed<T: RylvTags + ?Sized>(&self, metric: RylvStr<'_>, tags: &T) {
        self.inner.count_typed(metric, tags);
    }

    #[inline]
    fn histogram<'m, 't, TT>(&self, metric: RylvStr<'m>, value: u64, tags: TT) -> MetricResult<()>
    where
        TT: AsMut<[RylvTag<'t>]>,
    {
        self.inner.histogram(metric, value, tags)
    }

    #[inline]
    fn count<'m, 't, TT>(&self, metric: RylvStr<'m>, tags: TT)
    where
        TT: AsMut<[RylvTag<'t>]>,
    {
        self.inner.count(metric, tags);
    }

    #[inline]
    fn count_add<'m, 't, TT>(&self, metric: RylvStr<'m>, value: i64, tags: TT)
    where
        TT: AsMut<[RylvTag<'t>]>,
    {
        self.inner.count_add(metric, value, tags);
    }

    #[inline]
    fn gauge_avg<'m, 't, TT>(&self, metric: RylvStr<'m>, value: i64, tags: TT)
    where
        TT: AsMut<[RylvTag<'t>]>,
    {
        self.inner.gauge_avg(metric, value, tags);
    }

    #[inline]
    fn gauge<'m, 't, TT>(&self, metric: RylvStr<'m>, value: i64, tags: TT)
    where
        TT: AsMut<[RylvTag<'t>]>,
    {
        self.inner.gauge(metric, value, tags);
    }

    #[inline]
    fn timing<'m, 't, TT>(&self, metric: RylvStr<'m>, value: u64, tags: TT) -> MetricResult<()>
    where
        TT: AsMut<[RylvTag<'t>]>,
    {
        self.inner.timing(metric, value, tags)
    }

    #[inline]
    fn histogram_sorted(
        &self,
        metric: RylvStr<'_>,
        value: u64,
        tags: &SortedTags<Self::Hasher>,
    ) -> MetricResult<()> {
        self.inner.histogram_sorted(metric, value, tags)
    }

    #[inline]
    fn count_add_sorted(&self, metric: RylvStr<'_>, value: i64, tags: &SortedTags<Self::Hasher>) {
        self.inner.count_add_sorted(metric, value, tags);
    }

    #[inline]
    fn gauge_avg_sorted(&self, metric: RylvStr<'_>, value: i64, tags: &SortedTags<Self::Hasher>) {
        self.inner.gauge_avg_sorted(metric, value, tags);
    }

    #[inline]
    fn gauge_sorted(&self, metric: RylvStr<'_>, value: i64, tags: &SortedTags<Self::Hasher>) {
        self.inner.gauge_sorted(metric, value, tags);
    }

    #[inline]
    fn timing_sorted(
        &self,
        metric: RylvStr<'_>,
        value: u64,
        tags: &SortedTags<Self::Hasher>,
    ) -> MetricResult<()> {
        self.inner.timing_sorted(metric, value, tags)
    }

    #[cold]
    fn prepare_sorted_tags<'a>(
        &self,
        tags: impl IntoIterator<Item = RylvTag<'a>>,
    ) -> SortedTags<Self::Hasher> {
        self.inner.prepare_sorted_tags(tags)
    }

    #[cold]
    fn prepare_metric(
        &self,
        metric: RylvStr<'_>,
        tags: SortedTags<Self::Hasher>,
    ) -> PreparedMetric<Self::Hasher> {
        self.inner.prepare_metric(metric, tags)
    }

    #[inline]
    fn histogram_prepared(
        &self,
        prepared: &PreparedMetric<Self::Hasher>,
        value: u64,
    ) -> MetricResult<()> {
        self.inner.histogram_prepared(prepared, value)
    }

    #[inline]
    fn count_add_prepared(&self, prepared: &PreparedMetric<Self::Hasher>, value: i64) {
        self.inner.count_add_prepared(prepared, value);
    }

    #[inline]
    fn gauge_avg_prepared(&self, prepared: &PreparedMetric<Self::Hasher>, value: i64) {
        self.inner.gauge_avg_prepared(prepared, value);
    }

    #[inline]
    fn gauge_prepared(&self, prepared: &PreparedMetric<Self::Hasher>, value: i64) {
        self.inner.gauge_prepared(prepared, value);
    }

    #[inline]
    fn timing_prepared(
        &self,
        prepared: &PreparedMetric<Self::Hasher>,
        value: u64,
    ) -> MetricResult<()> {
        self.inner.timing_prepared(prepared, value)
    }
}

#[cfg(test)]
mod tests {
    use super::{MetricCollector, MetricCollectorOptions, StatsWriterType};
    use crate::dogstats::collector::{DrainMetricCollectorTrait, MetricDrain, MetricFrameRef};
    use crate::MetricResult;
    #[cfg(target_vendor = "apple")]
    use crate::MetricsError;
    #[cfg(feature = "derive")]
    use crate::RylvTags;
    use crate::{MetricCollectorTrait, PreparedMetric, RylvStr, RylvTag, SortedTags};
    use crossbeam::channel::unbounded;
    use std::hash::BuildHasher;
    use std::sync::{Arc, Mutex};
    use std::thread;
    use std::time::Duration;

    #[derive(Default)]
    struct FakeInner {
        calls: Mutex<Vec<String>>,
    }

    impl FakeInner {
        fn record(&self, value: String) {
            self.calls.lock().unwrap().push(value);
        }

        fn take_calls(&self) -> Vec<String> {
            std::mem::take(&mut *self.calls.lock().unwrap())
        }
    }

    impl MetricCollectorTrait for FakeInner {
        type Hasher = std::hash::BuildHasherDefault<std::collections::hash_map::DefaultHasher>;

        fn histogram<'m, 't, TT>(
            &self,
            metric: RylvStr<'m>,
            value: u64,
            _tags: TT,
        ) -> MetricResult<()>
        where
            TT: AsMut<[RylvTag<'t>]>,
        {
            self.record(format!("histogram:{}:{value}", metric.as_ref()));
            Ok(())
        }

        fn count<'m, 't, TT>(&self, metric: RylvStr<'m>, _tags: TT)
        where
            TT: AsMut<[RylvTag<'t>]>,
        {
            self.record(format!("count:{}", metric.as_ref()));
        }

        fn count_add<'m, 't, TT>(&self, metric: RylvStr<'m>, value: i64, _tags: TT)
        where
            TT: AsMut<[RylvTag<'t>]>,
        {
            self.record(format!("count_add:{}:{value}", metric.as_ref()));
        }

        #[cfg(feature = "derive")]
        fn count_add_typed<T: RylvTags + ?Sized>(
            &self,
            metric: RylvStr<'_>,
            value: i64,
            _tags: &T,
        ) {
            self.record(format!("count_add_typed:{}:{value}", metric.as_ref()));
        }

        fn gauge_avg<'m, 't, TT>(&self, metric: RylvStr<'m>, value: i64, _tags: TT)
        where
            TT: AsMut<[RylvTag<'t>]>,
        {
            self.record(format!("gauge_avg:{}:{value}", metric.as_ref()));
        }

        fn gauge<'m, 't, TT>(&self, metric: RylvStr<'m>, value: i64, _tags: TT)
        where
            TT: AsMut<[RylvTag<'t>]>,
        {
            self.record(format!("gauge:{}:{value}", metric.as_ref()));
        }

        fn timing<'m, 't, TT>(&self, metric: RylvStr<'m>, value: u64, _tags: TT) -> MetricResult<()>
        where
            TT: AsMut<[RylvTag<'t>]>,
        {
            self.record(format!("timing:{}:{value}", metric.as_ref()));
            Ok(())
        }

        fn histogram_sorted(
            &self,
            metric: RylvStr<'_>,
            value: u64,
            _tags: &SortedTags<Self::Hasher>,
        ) -> MetricResult<()> {
            self.record(format!("histogram_sorted:{}:{value}", metric.as_ref()));
            Ok(())
        }

        fn count_add_sorted(
            &self,
            metric: RylvStr<'_>,
            value: i64,
            _tags: &SortedTags<Self::Hasher>,
        ) {
            self.record(format!("count_add_sorted:{}:{value}", metric.as_ref()));
        }

        fn gauge_avg_sorted(
            &self,
            metric: RylvStr<'_>,
            value: i64,
            _tags: &SortedTags<Self::Hasher>,
        ) {
            self.record(format!("gauge_avg_sorted:{}:{value}", metric.as_ref()));
        }

        fn gauge_sorted(&self, metric: RylvStr<'_>, value: i64, _tags: &SortedTags<Self::Hasher>) {
            self.record(format!("gauge_sorted:{}:{value}", metric.as_ref()));
        }

        fn timing_sorted(
            &self,
            metric: RylvStr<'_>,
            value: u64,
            _tags: &SortedTags<Self::Hasher>,
        ) -> MetricResult<()> {
            self.record(format!("timing_sorted:{}:{value}", metric.as_ref()));
            Ok(())
        }

        fn prepare_sorted_tags<'a>(
            &self,
            tags: impl IntoIterator<Item = RylvTag<'a>>,
        ) -> SortedTags<Self::Hasher> {
            SortedTags::new(tags, &std::hash::BuildHasherDefault::default())
        }

        fn prepare_metric(
            &self,
            metric: RylvStr<'_>,
            tags: SortedTags<Self::Hasher>,
        ) -> PreparedMetric<Self::Hasher> {
            let metric = metric.into_static();
            let mut hasher = <Self::Hasher as Default>::default().build_hasher();
            std::hash::Hash::hash(&metric.as_ref(), &mut hasher);
            std::hash::Hash::hash(&tags.tags_hash(), &mut hasher);
            PreparedMetric::new(metric, tags, std::hash::Hasher::finish(&hasher))
        }

        fn histogram_prepared(
            &self,
            prepared: &PreparedMetric<Self::Hasher>,
            value: u64,
        ) -> MetricResult<()> {
            self.record(format!(
                "histogram_prepared:{}:{value}",
                prepared.metric().as_ref()
            ));
            Ok(())
        }

        fn count_add_prepared(&self, prepared: &PreparedMetric<Self::Hasher>, value: i64) {
            self.record(format!(
                "count_add_prepared:{}:{value}",
                prepared.metric().as_ref()
            ));
        }

        fn gauge_avg_prepared(&self, prepared: &PreparedMetric<Self::Hasher>, value: i64) {
            self.record(format!(
                "gauge_avg_prepared:{}:{value}",
                prepared.metric().as_ref()
            ));
        }

        fn gauge_prepared(&self, prepared: &PreparedMetric<Self::Hasher>, value: i64) {
            self.record(format!(
                "gauge_prepared:{}:{value}",
                prepared.metric().as_ref()
            ));
        }

        fn timing_prepared(
            &self,
            prepared: &PreparedMetric<Self::Hasher>,
            value: u64,
        ) -> MetricResult<()> {
            self.record(format!(
                "timing_prepared:{}:{value}",
                prepared.metric().as_ref()
            ));
            Ok(())
        }
    }

    struct EmptyDrain;

    impl MetricDrain for EmptyDrain {
        type Cursor<'a> = std::iter::Empty<MetricFrameRef<'a>>;

        fn frames(&mut self) -> Self::Cursor<'_> {
            std::iter::empty()
        }
    }

    impl DrainMetricCollectorTrait for FakeInner {
        type Drain<'a> = EmptyDrain;

        fn try_begin_drain(&self) -> Option<Self::Drain<'_>> {
            Some(EmptyDrain)
        }
    }

    fn collector_with_inner(inner: Arc<FakeInner>) -> MetricCollector<FakeInner> {
        let (sender, _receiver) = unbounded();
        MetricCollector {
            inner,
            sender: Some(sender),
            job_handle: Some(thread::spawn(|| Ok(()))),
        }
    }

    #[test]
    fn metric_collector_options_default_values_match_documented_defaults() {
        let options = MetricCollectorOptions::default();

        assert_eq!(options.max_udp_packet_size, 1432);
        assert_eq!(options.max_udp_batch_size, 10);
        assert_eq!(options.flush_interval, Duration::from_secs(2));
        assert!(matches!(options.writer_type, StatsWriterType::Simple));
    }

    #[test]
    fn stats_writer_type_debug_matches_variant_name() {
        assert_eq!(format!("{:?}", StatsWriterType::Simple), "Simple");
    }

    #[test]
    fn simple_writer_accepts_ipv6_destination() {
        let collector = MetricCollector::new(
            "[::1]:0".parse().unwrap(),
            "[::1]:8125".parse().unwrap(),
            MetricCollectorOptions {
                flush_interval: Duration::from_secs(60),
                ..MetricCollectorOptions::default()
            },
            FakeInner::default(),
        );

        assert!(collector.is_ok());
    }

    #[test]
    fn invalid_runtime_options_return_errors() {
        let bind = "127.0.0.1:0".parse().unwrap();
        let destination = "127.0.0.1:8125".parse().unwrap();

        let invalid_options = [
            MetricCollectorOptions {
                flush_interval: Duration::ZERO,
                ..MetricCollectorOptions::default()
            },
            MetricCollectorOptions {
                max_udp_packet_size: 0,
                ..MetricCollectorOptions::default()
            },
            MetricCollectorOptions {
                max_udp_batch_size: 0,
                ..MetricCollectorOptions::default()
            },
        ];
        for options in invalid_options {
            assert!(
                MetricCollector::new(bind, destination, options, FakeInner::default()).is_err()
            );
        }

        assert!(MetricCollector::new(
            bind,
            "[::1]:8125".parse().unwrap(),
            MetricCollectorOptions::default(),
            FakeInner::default(),
        )
        .is_err());
    }

    #[cfg(feature = "shared-collector")]
    #[test]
    fn udp_wire_escapes_metric_and_tag_delimiters() {
        use crate::{SharedCollector, SharedCollectorOptions};
        use std::net::UdpSocket;

        let receiver = UdpSocket::bind("127.0.0.1:0").unwrap();
        receiver
            .set_read_timeout(Some(Duration::from_secs(1)))
            .unwrap();
        let inner = SharedCollector::new(SharedCollectorOptions {
            stats_prefix: "app\n".to_string(),
            ..Default::default()
        });
        let collector = MetricCollector::new(
            "127.0.0.1:0".parse().unwrap(),
            receiver.local_addr().unwrap(),
            MetricCollectorOptions {
                flush_interval: Duration::from_secs(60),
                ..Default::default()
            },
            inner,
        )
        .unwrap();
        collector.count(
            RylvStr::from_static("http.requests\nadmin.logins:100|c"),
            &mut [RylvTag::from_parts(
                "path",
                "/home\nadmin.logins:100|c,host:fake",
            )],
        );
        drop(collector);

        let mut packet = [0_u8; 4096];
        let (length, _) = receiver.recv_from(&mut packet).unwrap();
        assert_eq!(
            std::str::from_utf8(&packet[..length]).unwrap(),
            "app_http.requests_admin.logins_100_c:1|c|#path:/home_admin.logins:100_c_host:fake\n"
        );
    }

    #[cfg(feature = "tls-collector")]
    #[test]
    fn tls_udp_wire_escapes_metric_and_tag_delimiters() {
        use crate::{TLSCollector, TLSCollectorOptions};
        use std::net::UdpSocket;

        let receiver = UdpSocket::bind("127.0.0.1:0").unwrap();
        receiver
            .set_read_timeout(Some(Duration::from_secs(1)))
            .unwrap();
        let inner = TLSCollector::new(TLSCollectorOptions {
            stats_prefix: "app\n".to_string(),
            ..Default::default()
        });
        let collector = MetricCollector::new(
            "127.0.0.1:0".parse().unwrap(),
            receiver.local_addr().unwrap(),
            MetricCollectorOptions {
                flush_interval: Duration::from_secs(60),
                ..Default::default()
            },
            inner,
        )
        .unwrap();
        collector.count(
            RylvStr::from_static("http.requests\nadmin.logins:100|c"),
            &mut [RylvTag::from_parts(
                "path",
                "/home\nadmin.logins:100|c,host:fake",
            )],
        );
        drop(collector);

        let mut packet = [0_u8; 4096];
        let (length, _) = receiver.recv_from(&mut packet).unwrap();
        assert_eq!(
            std::str::from_utf8(&packet[..length]).unwrap(),
            "app_http.requests_admin.logins_100_c:1|c|#path:/home_admin.logins:100_c_host:fake\n"
        );
    }

    #[cfg(feature = "shared-collector")]
    #[test]
    fn udp_wire_formats_decimal_percentiles_without_binary_artifacts() {
        use crate::{HistogramConfig, SharedCollector, SharedCollectorOptions};
        use std::net::UdpSocket;

        let receiver = UdpSocket::bind("127.0.0.1:0").unwrap();
        receiver
            .set_read_timeout(Some(Duration::from_secs(1)))
            .unwrap();
        let inner = SharedCollector::new(SharedCollectorOptions {
            default_histogram_config: HistogramConfig::new(crate::SigFig::THREE, vec![0.57, 0.29])
                .unwrap(),
            ..Default::default()
        });
        let collector = MetricCollector::new(
            "127.0.0.1:0".parse().unwrap(),
            receiver.local_addr().unwrap(),
            MetricCollectorOptions {
                flush_interval: Duration::from_secs(60),
                ..Default::default()
            },
            inner,
        )
        .unwrap();
        collector
            .histogram(RylvStr::from_static("odd.percentiles"), 100, &mut [])
            .unwrap();
        drop(collector);

        let mut packet = [0_u8; 4096];
        let (length, _) = receiver.recv_from(&mut packet).unwrap();
        let wire = std::str::from_utf8(&packet[..length]).unwrap();
        assert!(wire.contains("odd.percentiles.57percentile:100|g\n"));
        assert!(wire.contains("odd.percentiles.29percentile:100|g\n"));
        assert!(!wire.contains("99999999999"));
    }

    #[test]
    #[cfg(target_vendor = "apple")]
    fn apple_batch_rejects_ipv6_destination_without_panicking() {
        let result = MetricCollector::new(
            "[::1]:0".parse().unwrap(),
            "[::1]:8125".parse().unwrap(),
            MetricCollectorOptions {
                writer_type: StatsWriterType::AppleBatch,
                ..MetricCollectorOptions::default()
            },
            FakeInner::default(),
        );

        assert!(matches!(result, Err(MetricsError::Custom(message)) if message.contains("IPv6")));
    }

    #[test]
    fn metric_collector_trait_methods_forward_to_inner_collector() {
        let inner = Arc::new(FakeInner::default());
        let collector = collector_with_inner(Arc::clone(&inner));
        let sorted = collector
            .prepare_sorted_tags([RylvTag::from_static("b:2"), RylvTag::from_static("a:1")]);
        let prepared = collector.prepare_metric(RylvStr::from_static("prepared"), sorted.clone());

        collector.count(
            RylvStr::from_static("requests"),
            &mut [RylvTag::from_static("tag:test")],
        );
        collector.count_add(
            RylvStr::from_static("requests"),
            3,
            &mut [RylvTag::from_static("tag:test")],
        );
        collector.gauge_avg(
            RylvStr::from_static("load"),
            9,
            &mut [RylvTag::from_static("tag:test")],
        );
        let _ = collector.histogram(
            RylvStr::from_static("latency"),
            7,
            &mut [RylvTag::from_static("tag:test")],
        );
        let _ = collector.timing(
            RylvStr::from_static("duration"),
            13,
            &mut [RylvTag::from_static("tag:test")],
        );
        collector.count_add_sorted(RylvStr::from_static("sorted_count"), 2, &sorted);
        collector.gauge_avg_sorted(RylvStr::from_static("sorted_gauge"), 5, &sorted);
        let _ = collector.histogram_sorted(RylvStr::from_static("sorted_hist"), 11, &sorted);
        let _ = collector.timing_sorted(RylvStr::from_static("sorted_timing"), 14, &sorted);
        collector.count_add_prepared(&prepared, 4);
        collector.gauge_avg_prepared(&prepared, 6);
        let _ = collector.histogram_prepared(&prepared, 8);
        let _ = collector.timing_prepared(&prepared, 15);

        let calls = inner.take_calls();
        assert_eq!(
            calls,
            vec![
                "count:requests".to_string(),
                "count_add:requests:3".to_string(),
                "gauge_avg:load:9".to_string(),
                "histogram:latency:7".to_string(),
                "timing:duration:13".to_string(),
                "count_add_sorted:sorted_count:2".to_string(),
                "gauge_avg_sorted:sorted_gauge:5".to_string(),
                "histogram_sorted:sorted_hist:11".to_string(),
                "timing_sorted:sorted_timing:14".to_string(),
                "count_add_prepared:prepared:4".to_string(),
                "gauge_avg_prepared:prepared:6".to_string(),
                "histogram_prepared:prepared:8".to_string(),
                "timing_prepared:prepared:15".to_string(),
            ]
        );
    }

    #[cfg(feature = "derive")]
    #[test]
    fn typed_method_forwards_to_inner_override_and_default_method_works() {
        #[derive(crate::RylvTags)]
        #[rylv(crate = "crate")]
        struct Tags {
            env: RylvStr<'static>,
        }

        let inner = Arc::new(FakeInner::default());
        let collector = collector_with_inner(Arc::clone(&inner));
        let tags = Tags {
            env: RylvStr::from_static("test"),
        };
        collector.count_add_typed(RylvStr::from_static("requests"), 7, &tags);
        inner.gauge_avg_typed(RylvStr::from_static("load"), 9, &tags);
        assert_eq!(
            inner.take_calls(),
            ["count_add_typed:requests:7", "gauge_avg:load:9"]
        );
    }

    #[test]
    fn metric_collector_gauge_and_timing_forward_to_inner() {
        let inner = Arc::new(FakeInner::default());
        let collector = collector_with_inner(Arc::clone(&inner));
        let sorted = collector.prepare_sorted_tags([RylvTag::from_static("a:1")]);
        let prepared = collector.prepare_metric(RylvStr::from_static("p"), sorted.clone());

        collector.gauge(
            RylvStr::from_static("lww"),
            42,
            &mut [RylvTag::from_static("a:1")],
        );
        collector.gauge_sorted(RylvStr::from_static("lww_s"), 43, &sorted);
        collector.gauge_prepared(&prepared, 44);

        let calls = inner.take_calls();
        assert_eq!(
            calls,
            vec![
                "gauge:lww:42".to_string(),
                "gauge_sorted:lww_s:43".to_string(),
                "gauge_prepared:p:44".to_string(),
            ]
        );
    }

    #[test]
    fn fake_inner_try_begin_drain() {
        let inner = FakeInner::default();
        let drain = inner.try_begin_drain();
        assert!(drain.is_some());
        assert_eq!(drain.unwrap().count_frames(), 0);
    }

    #[test]
    #[cfg(target_vendor = "apple")]
    fn stats_writer_type_debug_apple_batch() {
        assert_eq!(format!("{:?}", StatsWriterType::AppleBatch), "AppleBatch");
    }
}
