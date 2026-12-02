#[cfg(feature = "shared-collector")]
pub use aggregator::Aggregator;
use std::{borrow::Cow, cmp::Ordering, sync::Arc};

mod aggregator;
pub mod collector;
#[cfg(feature = "udp")]
mod collector_udp;
mod format;
mod histogram_config;
#[cfg(feature = "udp")]
mod job;
pub mod macros;
#[cfg(feature = "udp")]
mod net;
mod slice_utils;
mod sorted_tags;
mod typed_tags;
#[cfg(feature = "udp")]
pub mod writer;
#[cfg(feature = "udp")]
mod writer_utils;
pub use aggregator::SigFig;
#[cfg(feature = "__bench-internals")]
pub use aggregator::{AggregatorEntryKey, LookupKey};
pub use collector::MetricCollectorTrait;
pub use collector::{DrainMetricCollectorTrait, MetricDrain};
pub use collector::{MetricFrameRef, MetricKind, MetricSuffix, MetricValue};
#[cfg(feature = "shared-collector")]
pub use collector::{SharedCollector, SharedCollectorOptions};
#[cfg(feature = "tls-collector")]
pub use collector::{TLSCollector, TLSCollectorOptions};
#[cfg(feature = "udp")]
pub use collector_udp::{
    MetricCollector, MetricCollectorOptions, StatsWriterType, DEFAULT_STATS_WRITER_TYPE,
};
pub use histogram_config::{HistogramBaseMetric, HistogramConfig};
pub use sorted_tags::{PreparedMetric, SortedTags};
#[doc(hidden)]
pub use typed_tags::TagValue;
pub use typed_tags::{RylvTags, RylvTagsGuard};

/// A flexible string type that can hold static references, borrowed references, or owned values.
/// Used for metric names and tags.
///
/// # Choosing the Right Variant
///
/// | Variant | When to use | `into_static()` cost |
/// |---------|-------------|-----------------|
/// | `RylvStr::Static` | Compile-time string literals (`from_static("...")`) | No allocation |
/// | `RylvStr::Borrowed` | Short-lived `&str` references (via `From<&str>`) | Copies into an `Arc<str>` |
/// | `RylvStr::Owned` | Runtime-generated strings (via `From<String>`) | Moves the existing `Arc` |
///
/// For best performance, use `RylvStr::from_static()` whenever the string is known
/// at compile time. This avoids heap allocation when the aggregator stores a new metric key.
#[derive(Debug, Clone)]
pub enum RylvStr<'a> {
    /// A borrowed `&'static str`. No allocation on `into_static()`.
    Static(&'static str),
    /// A borrowed non-static `&str`. Copied on `into_static()`.
    Borrowed(&'a str),
    /// An owned String stored in an `Arc` for cheap cloning.
    Owned(Arc<String>),
    /// An owned str stored in an `Arc` for cheap cloning.
    OwnedStr(Arc<str>),
}

impl RylvStr<'_> {
    /// Creates a `RylvStr::Static` from a `&'static str` for zero-copy conversion.
    #[inline]
    #[must_use]
    pub const fn from_static(s: &'static str) -> RylvStr<'static> {
        RylvStr::Static(s)
    }

    /// Converts this `RylvStr` into a `'static` variant, cloning borrowed data.
    #[inline]
    #[must_use]
    pub fn into_static(self) -> RylvStr<'static> {
        match self {
            RylvStr::Static(s) => RylvStr::Static(s),
            RylvStr::Borrowed(s) => RylvStr::OwnedStr(Arc::from(s)),
            RylvStr::Owned(s) => RylvStr::Owned(s),
            RylvStr::OwnedStr(s) => RylvStr::OwnedStr(s),
        }
    }
}

impl AsRef<str> for RylvStr<'_> {
    #[inline]
    fn as_ref(&self) -> &str {
        match self {
            RylvStr::Static(s) | RylvStr::Borrowed(s) => s,
            RylvStr::Owned(s) => s,
            RylvStr::OwnedStr(s) => s,
        }
    }
}

impl PartialEq for RylvStr<'_> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.as_ref() == other.as_ref()
    }
}

impl Eq for RylvStr<'_> {}

impl PartialOrd for RylvStr<'_> {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for RylvStr<'_> {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        self.as_ref().cmp(other.as_ref())
    }
}

impl<'a> From<&'a str> for RylvStr<'a> {
    #[inline]
    fn from(s: &'a str) -> Self {
        RylvStr::Borrowed(s)
    }
}

impl From<String> for RylvStr<'_> {
    #[inline]
    fn from(s: String) -> Self {
        RylvStr::Owned(Arc::from(s))
    }
}

impl From<Arc<String>> for RylvStr<'_> {
    #[inline]
    fn from(s: Arc<String>) -> Self {
        RylvStr::Owned(s)
    }
}

impl From<Arc<str>> for RylvStr<'_> {
    #[inline]
    fn from(s: Arc<str>) -> Self {
        RylvStr::OwnedStr(s)
    }
}

impl<'a> From<Cow<'a, str>> for RylvStr<'a> {
    #[inline]
    fn from(cow: Cow<'a, str>) -> Self {
        match cow {
            Cow::Borrowed(s) => RylvStr::Borrowed(s),
            Cow::Owned(s) => RylvStr::Owned(Arc::new(s)),
        }
    }
}

/// A tag that is either a pre-formatted full tag string or a key-value compound pair.
///
/// # Variants
///
/// | Variant | Example | Resolved form |
/// |---------|---------|---------------|
/// | `Full` | `RylvTag::from_static("env:prod")` | `"env:prod"` |
/// | `Compound` | `RylvTag::Compound(RylvStr::from_static("env"), RylvStr::from_static("prod"))` | `"env:prod"` |
///
/// `Full` is zero-cost when the tag is already in `key:value` format.
/// `Compound` joins key and value with `:` at resolution time (allocates).
#[derive(Debug, Clone)]
pub enum RylvTag<'a> {
    /// A pre-formatted tag string (e.g. `"env:prod"`).
    Full(RylvStr<'a>),
    /// A key-value pair joined with `:` on resolution.
    Compound(RylvStr<'a>, RylvStr<'a>),
}

impl<'a> From<&'a str> for RylvTag<'a> {
    #[inline]
    fn from(s: &'a str) -> Self {
        RylvTag::Full(RylvStr::from(s))
    }
}

impl From<String> for RylvTag<'_> {
    #[inline]
    fn from(value: String) -> Self {
        RylvTag::Full(RylvStr::from(value))
    }
}

impl From<Arc<String>> for RylvTag<'_> {
    #[inline]
    fn from(value: Arc<String>) -> Self {
        RylvTag::Full(RylvStr::from(value))
    }
}

impl From<Arc<str>> for RylvTag<'_> {
    #[inline]
    fn from(value: Arc<str>) -> Self {
        RylvTag::Full(RylvStr::from(value))
    }
}

impl<'a> From<RylvStr<'a>> for RylvTag<'a> {
    #[inline]
    fn from(s: RylvStr<'a>) -> Self {
        RylvTag::Full(s)
    }
}

impl<'a> From<Cow<'a, str>> for RylvTag<'a> {
    #[inline]
    fn from(cow: Cow<'a, str>) -> Self {
        RylvTag::Full(RylvStr::from(cow))
    }
}

impl<'a, K, V> From<(K, V)> for RylvTag<'a>
where
    K: Into<RylvStr<'a>>,
    V: Into<RylvStr<'a>>,
{
    #[inline]
    fn from((key, value): (K, V)) -> Self {
        Self::from_parts(key, value)
    }
}

impl<'a> RylvTag<'a> {
    /// Creates a compound tag from a key and a value.
    ///
    /// Use [`RylvStr::from_static`] for static parts to preserve zero-copy storage.
    #[inline]
    #[must_use]
    pub fn from_parts(key: impl Into<RylvStr<'a>>, value: impl Into<RylvStr<'a>>) -> Self {
        Self::Compound(key.into(), value.into())
    }
}

impl RylvTag<'_> {
    /// Returns the length of the resolved tag string in bytes.
    #[inline]
    #[must_use]
    pub fn len(&self) -> usize {
        match self {
            RylvTag::Full(t) => t.as_ref().len(),
            RylvTag::Compound(k, v) => k.as_ref().len() + v.as_ref().len() + 1,
        }
    }

    /// Returns `true` when the resolved tag string is empty.
    #[inline]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn push_tag(&self, buffer: &mut String) {
        match self {
            RylvTag::Full(tag) => {
                buffer.push_str(tag.as_ref());
            }
            RylvTag::Compound(k, v) => {
                buffer.push_str(k.as_ref());
                buffer.push(':');
                buffer.push_str(v.as_ref());
            }
        }
    }

    #[inline]
    pub(crate) fn resolved_bytes(&self) -> impl Iterator<Item = u8> + '_ {
        let parts: [&[u8]; 3] = match self {
            RylvTag::Full(tag) => [tag.as_ref().as_bytes(), b"", b""],
            RylvTag::Compound(key, value) => {
                [key.as_ref().as_bytes(), b":", value.as_ref().as_bytes()]
            }
        };
        parts.into_iter().flatten().copied()
    }

    /// Converts this tag into a `'static` variant, cloning borrowed data.
    #[inline]
    #[must_use]
    pub fn into_static_tag(self) -> RylvTag<'static> {
        match self {
            RylvTag::Compound(key, value) => {
                RylvTag::Compound(key.into_static(), value.into_static())
            }
            RylvTag::Full(s) => RylvTag::Full(s.into_static()),
        }
    }

    /// Creates a `RylvTag::Full` wrapping a `RylvStr::Static` for zero-copy usage.
    #[inline]
    #[must_use]
    pub const fn from_static(s: &'static str) -> RylvTag<'static> {
        RylvTag::Full(RylvStr::from_static(s))
    }

    /// Creates a `RylvTag::Compound` wrapping a `RylvStr::Static` for zero-copy usage for key and value.
    #[inline]
    #[must_use]
    pub const fn from_static_compound(key: &'static str, value: &'static str) -> RylvTag<'static> {
        RylvTag::Compound(RylvStr::from_static(key), RylvStr::from_static(value))
    }
}

fn resolve_tags<'a, I>(tags: I) -> Vec<RylvTag<'static>>
where
    I: IntoIterator<Item = RylvTag<'a>>,
{
    tags.into_iter().map(RylvTag::into_static_tag).collect()
}

impl Eq for RylvTag<'_> {}
impl PartialEq for RylvTag<'_> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (RylvTag::Full(left), RylvTag::Full(right)) => left == right,
            (
                RylvTag::Compound(left_key, left_value),
                RylvTag::Compound(right_key, right_value),
            ) if left_key.as_ref().len() == right_key.as_ref().len() => {
                left_key == right_key && left_value == right_value
            }
            _ => self.resolved_bytes().eq(other.resolved_bytes()),
        }
    }
}

impl Ord for RylvTag<'_> {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (RylvTag::Full(left), RylvTag::Full(right)) => left.cmp(right),
            (
                RylvTag::Compound(left_key, left_value),
                RylvTag::Compound(right_key, right_value),
            ) if left_key.as_ref().len() == right_key.as_ref().len() => left_key
                .cmp(right_key)
                .then_with(|| left_value.cmp(right_value)),
            _ => self.resolved_bytes().cmp(other.resolved_bytes()),
        }
    }
}

impl PartialOrd for RylvTag<'_> {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cmp::Ordering;
    use std::sync::Arc;

    // --- RylvStr tests ---

    #[test]
    fn rylv_str_partial_eq() {
        let a = RylvStr::from_static("hello");
        let b = RylvStr::from("hello".to_string());
        let c = RylvStr::Borrowed("hello");
        let d = RylvStr::OwnedStr(Arc::from("hello"));
        assert_eq!(a, b);
        assert_eq!(a, c);
        assert_eq!(a, d);
        assert_eq!(b, d);
        assert_ne!(a, RylvStr::from_static("world"));
    }

    #[test]
    fn rylv_str_partial_ord() {
        let a = RylvStr::from_static("abc");
        let b = RylvStr::from_static("def");
        assert!(a < b);
        assert_eq!(a.partial_cmp(&a), Some(Ordering::Equal));
    }

    #[test]
    fn rylv_str_from_arc_string() {
        let arc = Arc::new("test".to_string());
        let s = RylvStr::from(arc);
        assert_eq!(s.as_ref(), "test");
    }

    #[test]
    fn rylv_str_from_arc_str() {
        let arc: Arc<str> = Arc::from("test");
        let s = RylvStr::from(arc);
        assert_eq!(s.as_ref(), "test");
    }

    #[test]
    fn rylv_str_from_cow_borrowed() {
        let cow = Cow::Borrowed("hello");
        let s = RylvStr::from(cow);
        assert_eq!(s.as_ref(), "hello");
    }

    #[test]
    fn rylv_str_from_cow_owned() {
        let cow: Cow<'_, str> = Cow::Owned("hello".to_string());
        let s = RylvStr::from(cow);
        assert_eq!(s.as_ref(), "hello");
    }

    #[test]
    fn rylv_str_into_static_owned_str() {
        let s = RylvStr::OwnedStr(Arc::from("test"));
        let st = s.into_static();
        assert_eq!(st.as_ref(), "test");
    }

    // --- RylvTag tests ---

    #[test]
    fn rylv_tag_from_str() {
        let tag = RylvTag::from("env:prod");
        assert_eq!(tag.len(), 8);
    }

    #[test]
    fn rylv_tag_from_arc_string() {
        let arc = Arc::new("env:prod".to_string());
        let tag = RylvTag::from(arc);
        assert_eq!(tag.len(), 8);
    }

    #[test]
    fn rylv_tag_from_arc_str() {
        let arc: Arc<str> = Arc::from("env:prod");
        let tag = RylvTag::from(arc);
        assert_eq!(tag.len(), 8);
    }

    #[test]
    fn rylv_tag_from_cow() {
        let cow: Cow<'_, str> = Cow::Owned("env:prod".to_string());
        let tag = RylvTag::from(cow);
        assert_eq!(tag.len(), 8);
    }

    #[test]
    fn rylv_tag_from_static() {
        let tag = RylvTag::from_static("env:prod");
        assert_eq!(tag.len(), 8);
    }

    #[test]
    fn rylv_tag_from_parts_borrows_dynamic_parts() {
        let key = String::from("route");
        let value = String::from("/users");
        let tag = RylvTag::from_parts(key.as_str(), value.as_str());
        assert!(matches!(
            tag,
            RylvTag::Compound(RylvStr::Borrowed("route"), RylvStr::Borrowed("/users"))
        ));
        assert_eq!(tag, RylvTag::from_static("route:/users"));
    }

    #[test]
    fn rylv_tag_from_tuple_accepts_mixed_owned_parts() {
        let tag: RylvTag<'_> = (String::from("route"), Arc::<str>::from("/users")).into();
        assert!(matches!(
            tag,
            RylvTag::Compound(RylvStr::Owned(_), RylvStr::OwnedStr(_))
        ));
        assert_eq!(tag, RylvTag::from_static("route:/users"));
    }

    #[test]
    fn rylv_tag_from_tuple_preserves_explicit_static_parts() {
        let tag: RylvTag<'_> = (RylvStr::from_static("env"), RylvStr::from_static("prod")).into();
        assert!(matches!(
            tag,
            RylvTag::Compound(RylvStr::Static("env"), RylvStr::Static("prod"))
        ));
        assert_eq!(tag, RylvTag::from_static_compound("env", "prod"));
    }

    #[test]
    fn rylv_tag_compound_len() {
        let tag = RylvTag::Compound(RylvStr::from_static("env"), RylvStr::from_static("prod"));
        assert_eq!(tag.len(), 8); // "env" + ":" + "prod"
    }

    #[test]
    fn rylv_tag_is_empty() {
        let tag = RylvTag::from_static("");
        assert!(tag.is_empty());

        let tag = RylvTag::from_static("env:prod");
        assert!(!tag.is_empty());
    }

    #[test]
    fn rylv_tag_push_tag_compound() {
        let tag = RylvTag::Compound(RylvStr::from_static("env"), RylvStr::from_static("prod"));
        let mut buf = String::new();
        tag.push_tag(&mut buf);
        assert_eq!(buf, "env:prod");
    }

    #[test]
    fn rylv_tag_push_tag_full() {
        let tag = RylvTag::from_static("env:prod");
        let mut buf = String::new();
        tag.push_tag(&mut buf);
        assert_eq!(buf, "env:prod");
    }

    #[test]
    fn rylv_tag_into_static_tag_compound() {
        let tag = RylvTag::Compound(RylvStr::Borrowed("env"), RylvStr::Borrowed("prod"));
        let st = tag.into_static_tag();
        let mut buf = String::new();
        st.push_tag(&mut buf);
        assert_eq!(buf, "env:prod");
    }

    // --- Cross-variant PartialEq ---

    #[test]
    fn rylv_tag_eq_full_full() {
        let a = RylvTag::from_static("env:prod");
        let b = RylvTag::from_static("env:prod");
        assert_eq!(a, b);
    }

    #[test]
    fn rylv_tag_eq_full_compound() {
        let full = RylvTag::from_static("env:prod");
        let compound = RylvTag::Compound(RylvStr::from_static("env"), RylvStr::from_static("prod"));
        assert_eq!(full, compound);
        assert_eq!(compound, full);
    }

    #[test]
    fn rylv_tag_eq_compound_compound() {
        let a = RylvTag::Compound(RylvStr::from_static("env"), RylvStr::from_static("prod"));
        let b = RylvTag::Compound(RylvStr::from_static("env"), RylvStr::from_static("prod"));
        assert_eq!(a, b);
    }

    #[test]
    fn rylv_tag_neq_full_compound_different_value() {
        let full = RylvTag::from_static("env:staging");
        let compound = RylvTag::Compound(RylvStr::from_static("env"), RylvStr::from_static("prod"));
        assert_ne!(full, compound);
    }

    // --- Cross-variant Ord ---

    #[test]
    fn rylv_tag_ord_full_full() {
        let a = RylvTag::from_static("az:use1");
        let b = RylvTag::from_static("env:prod");
        assert!(a < b);
    }

    #[test]
    fn rylv_tag_ord_full_compound_equal() {
        let full = RylvTag::from_static("env:prod");
        let compound = RylvTag::Compound(RylvStr::from_static("env"), RylvStr::from_static("prod"));
        assert_eq!(full.cmp(&compound), Ordering::Equal);
    }

    #[test]
    fn rylv_tag_ord_compound_full_less() {
        let compound = RylvTag::Compound(RylvStr::from_static("az"), RylvStr::from_static("use1"));
        let full = RylvTag::from_static("env:prod");
        assert!(compound < full);
    }

    #[test]
    fn rylv_tag_ord_compound_compound() {
        let a = RylvTag::Compound(RylvStr::from_static("az"), RylvStr::from_static("use1"));
        let b = RylvTag::Compound(RylvStr::from_static("env"), RylvStr::from_static("prod"));
        assert!(a < b);

        let c = RylvTag::Compound(RylvStr::from_static("env"), RylvStr::from_static("alpha"));
        let d = RylvTag::Compound(RylvStr::from_static("env"), RylvStr::from_static("beta"));
        assert!(c < d);
    }

    #[test]
    fn rylv_tag_partial_ord() {
        let a = RylvTag::from_static("az:use1");
        let b = RylvTag::from_static("env:prod");
        assert_eq!(a.partial_cmp(&b), Some(Ordering::Less));
    }

    // --- resolved form comparison tests ---

    #[test]
    fn helper_eq_matching() {
        let full = RylvTag::from_static("env:prod");
        let compound = RylvTag::from_static_compound("env", "prod");
        assert_eq!(full, compound);
    }

    #[test]
    fn helper_eq_different_key() {
        let full = RylvTag::from_static("env:prod");
        let compound = RylvTag::from_static_compound("az", "prod");
        assert_ne!(full, compound);
    }

    #[test]
    fn helper_eq_different_value() {
        let full = RylvTag::from_static("env:prod");
        let compound = RylvTag::from_static_compound("env", "staging");
        assert_ne!(full, compound);
    }

    #[test]
    fn helper_cmp_equal() {
        let full = RylvTag::from_static("env:prod");
        let compound = RylvTag::from_static_compound("env", "prod");
        assert_eq!(full.cmp(&compound), Ordering::Equal);
    }

    #[test]
    fn helper_cmp_key_less() {
        let full = RylvTag::from_static("az:use1");
        let compound = RylvTag::from_static_compound("env", "prod");
        assert_eq!(full.cmp(&compound), Ordering::Less);
    }

    #[test]
    fn helper_cmp_key_greater() {
        let full = RylvTag::from_static("zzz:val");
        let compound = RylvTag::from_static_compound("env", "prod");
        assert_eq!(full.cmp(&compound), Ordering::Greater);
    }

    #[test]
    fn helper_cmp_r_shorter_than_key() {
        let full = RylvTag::from_static("en");
        let compound = RylvTag::from_static_compound("env", "prod");
        assert_eq!(full.cmp(&compound), Ordering::Less);
    }

    #[test]
    fn helper_cmp_separator_mismatch() {
        // 'e' < ':' is false, 'e' > ':' in ASCII
        let full = RylvTag::from_static("enveprod");
        let compound = RylvTag::from_static_compound("env", "prod");
        assert_eq!(full.cmp(&compound), Ordering::Greater);
    }

    // --- resolve_tags ---

    #[test]
    fn resolve_tags_converts_to_static() {
        let tags = vec![
            RylvTag::Full(RylvStr::Borrowed("env:prod")),
            RylvTag::Compound(RylvStr::Borrowed("az"), RylvStr::Borrowed("use1")),
        ];
        let resolved = resolve_tags(tags);
        assert_eq!(resolved.len(), 2);
        let mut buf = String::new();
        resolved[1].push_tag(&mut buf);
        assert_eq!(buf, "az:use1");
    }

    // --- Additional edge cases for cmp ---

    #[test]
    fn helper_cmp_r_equals_key_no_separator() {
        // r == k exactly, no separator → Less
        let full = RylvTag::from_static("env");
        let compound = RylvTag::from_static_compound("env", "prod");
        assert_eq!(full.cmp(&compound), Ordering::Less);
    }

    #[test]
    fn helper_cmp_empty_value() {
        // r = "env:", k = "env", v = "" → rest="" == v="" → Equal
        let full = RylvTag::from_static("env:");
        let compound = RylvTag::from_static_compound("env", "");
        assert_eq!(full.cmp(&compound), Ordering::Equal);
    }

    // --- From<String> for RylvTag ---

    #[test]
    fn rylv_tag_from_string() {
        let tag = RylvTag::from("env:prod".to_string());
        assert_eq!(tag.len(), 8);
    }

    // --- RylvStr::Borrowed via From<&str> coverage ---

    #[test]
    fn rylv_str_from_borrowed_str() {
        let s = "hello";
        let rs: RylvStr<'_> = RylvStr::from(s);
        assert_eq!(rs.as_ref(), "hello");
    }

    // --- RylvStr::OwnedStr AsRef coverage ---

    #[test]
    fn rylv_str_owned_str_as_ref() {
        let s = RylvStr::OwnedStr(Arc::from("test"));
        assert_eq!(s.as_ref(), "test");
    }

    #[test]
    fn rylv_tag_unicode_comparison_is_safe() {
        let unicode = RylvTag::from_static("é:🔑");
        let equivalent = RylvTag::from_static_compound("é", "🔑");
        assert_eq!(unicode.cmp(&equivalent), Ordering::Equal);

        let mut tags = [unicode, RylvTag::from_static_compound("a", "value")];
        tags.sort_unstable();
    }

    #[test]
    fn rylv_tag_order_is_transitive_for_previous_cycle() {
        let first = RylvTag::from_static("a!");
        let second = RylvTag::from_static("a:");
        let third = RylvTag::from_static_compound("a", "a");

        assert!(first < second);
        assert!(second < third);
        assert!(first < third);
    }

    #[test]
    fn rylv_tag_equivalence_uses_complete_resolved_form() {
        let full = RylvTag::from_static("k::v");
        let split_in_key = RylvTag::from_static_compound("k:", "v");
        let split_in_value = RylvTag::from_static_compound("k", ":v");

        assert_eq!(full, split_in_key);
        assert_eq!(full, split_in_value);
        assert_eq!(split_in_key, split_in_value);
        assert_eq!(split_in_key.cmp(&split_in_value), Ordering::Equal);
    }
}
