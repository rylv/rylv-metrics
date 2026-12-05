//! Plain-decimal float formatting for `DogStatsD` values.

use std::fmt::Write as _;

#[cfg(any(feature = "udp", test))]
use crate::dogstats::collector::MetricValue;
#[cfg(any(feature = "udp", test))]
use itoa::Buffer;

/// Formats a frame value into reusable buffers.
///
/// The returned string is valid until the selected buffer is used again.
#[cfg(any(feature = "udp", test))]
pub fn format_value<'a>(
    value: MetricValue,
    int_buffer: &'a mut Buffer,
    float_buffer: &'a mut String,
) -> &'a str {
    match value {
        MetricValue::Int(value) => int_buffer.format(value),
        MetricValue::Float(value) => format_float(value, float_buffer),
    }
}

/// Formats a float as a plain decimal: never scientific notation, no grouping
/// separators, at most 6 fraction digits with ties rounded to even (over the
/// exact binary value), and trailing fraction zeros omitted. This matches the
/// double formatting of the established `DogStatsD` client libraries.
///
/// Non-finite values format as `NaN` / `inf` / `-inf` (means of non-empty
/// windows are always finite). Values with more than 40 integer digits are
/// outside the metric domain and are printed in full.
pub fn format_float(value: f64, out: &mut String) -> &str {
    out.clear();
    // `{value:.6}` rounds the exact binary value half-to-even.
    let _ = write!(out, "{value:.6}");
    if out.contains('.') {
        while out.ends_with('0') {
            out.pop();
        }
        if out.ends_with('.') {
            out.pop();
        }
    }
    out.as_str()
}

/// Converts a percentile fraction to the decimal suffix used in metric names.
/// Moving the decimal point in its shortest representation avoids binary
/// multiplication artifacts such as `56.99999999999999percentile` for 0.57.
#[cfg(any(feature = "udp", test))]
pub fn format_percentile_suffix(percentile: f64) -> String {
    if percentile == 0.0 {
        return ".0percentile".to_string();
    }
    let shortest = percentile.to_string();
    let (mantissa, exponent) = shortest
        .split_once(['e', 'E'])
        .map_or((shortest.as_str(), 0), |(mantissa, exponent)| {
            (mantissa, exponent.parse::<i32>().unwrap_or(0))
        });
    let decimal_position = i32::try_from(mantissa.find('.').unwrap_or(mantissa.len())).unwrap_or(0);
    let digits: String = mantissa
        .chars()
        .filter(|character| *character != '.')
        .collect();
    let shifted_position = decimal_position + exponent + 2;

    let (integer, fraction) = if shifted_position <= 0 {
        (
            String::from("0"),
            format!(
                "{}{}",
                "0".repeat(usize::try_from(-shifted_position).unwrap_or(0)),
                digits
            ),
        )
    } else {
        let position = usize::try_from(shifted_position).unwrap_or(0);
        let mut padded = digits;
        if padded.len() < position {
            padded.push_str(&"0".repeat(position - padded.len()));
        }
        let (integer, fraction) = padded.split_at(position);
        (integer.to_string(), fraction.to_string())
    };

    let integer = integer.trim_start_matches('0');
    let integer = if integer.is_empty() { "0" } else { integer };
    let fraction = fraction.trim_end_matches('0');
    if fraction.is_empty() {
        format!(".{integer}percentile")
    } else {
        format!(".{integer}.{fraction}percentile")
    }
}

#[cfg(test)]
mod tests {
    use super::{format_float, format_value};
    use crate::dogstats::collector::MetricValue;
    use itoa::Buffer;

    fn fmt(value: f64) -> String {
        format_float(value, &mut String::new()).to_owned()
    }

    #[test]
    fn formats_plain_decimal_without_trailing_zeros() {
        assert_eq!(fmt(1.0), "1");
        assert_eq!(fmt(1.5), "1.5");
        assert_eq!(fmt(100.0), "100");
        assert_eq!(fmt(0.5), "0.5");
        assert_eq!(fmt(-0.25), "-0.25");
        assert_eq!(fmt(1.000_000_1), "1");
        assert_eq!(fmt(0.000_000_4), "0");
        assert_eq!(fmt(-0.0), "-0");
        assert_eq!(fmt(0.0), "0");
        assert_eq!(fmt(123_456_789.123_456_8), "123456789.123457");
        // Ties over the exact binary value round half-to-even.
        assert_eq!(fmt(1.000_000_5), "1.000001");
        assert_eq!(fmt(2.000_000_5), "2.000001");
        assert_eq!(fmt(0.000_000_5), "0");
        assert_eq!(fmt(0.000_001_5), "0.000002");
    }

    #[test]
    fn format_value_reuses_buffers_across_value_types() {
        let mut int_buffer = Buffer::new();
        let mut float_buffer = String::new();

        assert_eq!(
            format_value(MetricValue::Float(1.25), &mut int_buffer, &mut float_buffer),
            "1.25"
        );
        assert_eq!(
            format_value(MetricValue::Int(-42), &mut int_buffer, &mut float_buffer),
            "-42"
        );
        assert_eq!(
            format_value(MetricValue::Float(2.5), &mut int_buffer, &mut float_buffer),
            "2.5"
        );
    }

    #[test]
    fn percentile_suffix_uses_decimal_fraction() {
        use super::format_percentile_suffix;

        assert_eq!(format_percentile_suffix(0.57), ".57percentile");
        assert_eq!(format_percentile_suffix(0.29), ".29percentile");
        assert_eq!(format_percentile_suffix(-0.0), ".0percentile");
        assert_eq!(format_percentile_suffix(0.955), ".95.5percentile");
        assert_eq!(
            format_percentile_suffix(0.000_000_001),
            ".0.0000001percentile"
        );
    }
}
