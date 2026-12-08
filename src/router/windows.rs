//! Rolling 1m/5m/1h latency/error windows and 1h bucketed series.

use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

/// Rolling window definitions matching v1 `/stats.json`.
pub const WINDOWS: [(&str, f64); 3] = [("1m", 60.0), ("5m", 300.0), ("1h", 3600.0)];

/// Default ring buffer capacity for recorded requests.
pub const HISTORY_MAX: usize = 65536;

/// One completed request sample stored in the router's rolling history.
#[derive(Debug, Clone, PartialEq)]
pub struct TrafficRecord {
    pub ts: f64,
    pub backend: Option<String>,
    pub is_error: bool,
    pub ttfb_ms: Option<f64>,
    pub duration_ms: Option<f64>,
    pub bytes_in: u64,
    pub bytes_out: u64,
}

/// Round to 2 decimal places.
pub fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

/// Round to 4 decimal places.
pub fn round4(v: f64) -> f64 {
    (v * 10000.0).round() / 10000.0
}

/// Linear-interpolated percentile over a pre-sorted slice.
pub fn percentile(sorted_vals: &[f64], pct: f64) -> Option<f64> {
    if sorted_vals.is_empty() {
        return None;
    }
    if sorted_vals.len() == 1 {
        return Some(round2(sorted_vals[0]));
    }
    let k = (sorted_vals.len() - 1) as f64 * (pct / 100.0);
    let lo = k.floor() as usize;
    let hi = (lo + 1).min(sorted_vals.len() - 1);
    let val = sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (k - lo as f64);
    Some(round2(val))
}

/// p50/p90/p99 latency summary in milliseconds.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PercentileSummary {
    pub p50: Option<f64>,
    pub p90: Option<f64>,
    pub p99: Option<f64>,
}

/// Compute p50, p90, p99 percentiles from an unsorted slice.
pub fn percentiles(vals: &[f64]) -> PercentileSummary {
    let mut sorted = vals.to_vec();
    sorted.sort_by(f64::total_cmp);
    PercentileSummary {
        p50: percentile(&sorted, 50.0),
        p90: percentile(&sorted, 90.0),
        p99: percentile(&sorted, 99.0),
    }
}

/// Summary metrics for one rolling window (`1m`, `5m`, or `1h`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct WindowSummary {
    pub requests: usize,
    pub errors: usize,
    pub error_rate: f64,
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub ttfb_ms: PercentileSummary,
    pub duration_ms: PercentileSummary,
}

/// Summarize an iterator of traffic records into a `WindowSummary`.
pub fn summarize_window<'a>(recs: impl Iterator<Item = &'a TrafficRecord>) -> WindowSummary {
    let mut reqs = 0usize;
    let mut errs = 0usize;
    let mut bytes_in = 0u64;
    let mut bytes_out = 0u64;
    let mut ttfbs = Vec::new();
    let mut durs = Vec::new();

    for r in recs {
        reqs += 1;
        if r.is_error {
            errs += 1;
        }
        bytes_in += r.bytes_in;
        bytes_out += r.bytes_out;
        if let Some(t) = r.ttfb_ms {
            ttfbs.push(t);
        }
        if let Some(d) = r.duration_ms {
            durs.push(d);
        }
    }

    let error_rate = if reqs > 0 {
        round4(errs as f64 / reqs as f64)
    } else {
        0.0
    };

    WindowSummary {
        requests: reqs,
        errors: errs,
        error_rate,
        bytes_in,
        bytes_out,
        ttfb_ms: percentiles(&ttfbs),
        duration_ms: percentiles(&durs),
    }
}

/// Compute rolling `1m`, `5m`, and `1h` window summaries relative to `now`.
pub fn windows_for(recs: &[TrafficRecord], now: f64) -> IndexMap<String, WindowSummary> {
    let mut out = IndexMap::with_capacity(WINDOWS.len());
    for &(label, span) in &WINDOWS {
        let summary = summarize_window(recs.iter().filter(|r| now - r.ts <= span));
        out.insert(label.to_string(), summary);
    }
    out
}

/// 60 one-minute request/error/p90-TTFB buckets over the past hour (index 59 is newest).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Series1h {
    pub requests: Vec<u64>,
    pub errors: Vec<u64>,
    #[serde(default)]
    pub ttfb_p90_ms: Vec<Option<f64>>,
}

/// Bucket traffic records into 60 one-minute bins over the last 3600 seconds.
pub fn summarize_series(recs: &[TrafficRecord], now: f64) -> Series1h {
    let mut req_bins = vec![0u64; 60];
    let mut err_bins = vec![0u64; 60];
    let mut ttfb_bins: Vec<Vec<f64>> = vec![Vec::new(); 60];
    for r in recs {
        let age = now - r.ts;
        if age > 3600.0 {
            continue;
        }
        let bin = (age / 60.0).floor() as isize;
        let idx = 59 - bin.clamp(0, 59) as usize;
        req_bins[idx] += 1;
        if r.is_error {
            err_bins[idx] += 1;
        }
        if let Some(t) = r.ttfb_ms.filter(|v| v.is_finite()) {
            ttfb_bins[idx].push(t);
        }
    }
    let ttfb_p90_ms = ttfb_bins
        .into_iter()
        .map(|mut bin| {
            bin.sort_by(f64::total_cmp);
            percentile(&bin, 90.0)
        })
        .collect();
    Series1h {
        requests: req_bins,
        errors: err_bins,
        ttfb_p90_ms,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_percentiles_parity() {
        assert_eq!(
            percentiles(&[]),
            PercentileSummary {
                p50: None,
                p90: None,
                p99: None
            }
        );
        assert_eq!(
            percentiles(&[42.5]),
            PercentileSummary {
                p50: Some(42.5),
                p90: Some(42.5),
                p99: Some(42.5)
            }
        );
        let shuffled_101: Vec<f64> = (0..101).map(|i| ((i * 37) % 101) as f64).collect();
        assert_eq!(
            percentiles(&shuffled_101),
            PercentileSummary {
                p50: Some(50.0),
                p90: Some(90.0),
                p99: Some(99.0)
            }
        );
        let seq_100: Vec<f64> = (1..=100).map(|i| i as f64).collect();
        assert_eq!(
            percentiles(&seq_100),
            PercentileSummary {
                p50: Some(50.5),
                p90: Some(90.1),
                p99: Some(99.01)
            }
        );
    }

    #[test]
    fn test_windows_and_series_1h() {
        let recs = vec![
            TrafficRecord {
                ts: 3200.0,
                backend: Some("A".into()),
                is_error: false,
                ttfb_ms: Some(100.0),
                duration_ms: Some(500.0),
                bytes_in: 300,
                bytes_out: 600,
            },
            TrafficRecord {
                ts: 3200.0,
                backend: Some("A".into()),
                is_error: true,
                ttfb_ms: Some(200.0),
                duration_ms: Some(700.0),
                bytes_in: 300,
                bytes_out: 100,
            },
            TrafficRecord {
                ts: 4880.0,
                backend: Some("B".into()),
                is_error: false,
                ttfb_ms: Some(40.0),
                duration_ms: Some(200.0),
                bytes_in: 150,
                bytes_out: 400,
            },
            TrafficRecord {
                ts: 4880.0,
                backend: Some("B".into()),
                is_error: false,
                ttfb_ms: Some(60.0),
                duration_ms: Some(300.0),
                bytes_in: 150,
                bytes_out: 500,
            },
            TrafficRecord {
                ts: 4980.0,
                backend: Some("A".into()),
                is_error: false,
                ttfb_ms: Some(10.0),
                duration_ms: Some(100.0),
                bytes_in: 50,
                bytes_out: 120,
            },
            TrafficRecord {
                ts: 4980.0,
                backend: Some("B".into()),
                is_error: true,
                ttfb_ms: Some(30.0),
                duration_ms: Some(400.0),
                bytes_in: 60,
                bytes_out: 80,
            },
        ];

        let now = 5000.0;
        let w = windows_for(&recs, now);
        assert_eq!(w["1m"].requests, 2);
        assert_eq!(w["1m"].errors, 1);
        assert_eq!(w["5m"].requests, 4);
        assert_eq!(w["5m"].errors, 1);
        assert_eq!(w["1h"].requests, 6);
        assert_eq!(w["1h"].errors, 2);

        let s = summarize_series(&recs, now);
        assert_eq!(s.requests.len(), 60);
        assert_eq!(s.errors.len(), 60);
        assert_eq!(s.ttfb_p90_ms.len(), 60);
        assert_eq!(s.requests.iter().sum::<u64>(), 6);
        assert_eq!(s.errors.iter().sum::<u64>(), 2);
        assert_eq!((s.requests[59], s.errors[59]), (2, 1));
        assert_eq!((s.requests[57], s.errors[57]), (2, 0));
        assert_eq!((s.requests[29], s.errors[29]), (2, 1));
        assert_eq!(s.ttfb_p90_ms[59], Some(28.0));
        assert_eq!(s.ttfb_p90_ms[57], Some(58.0));
        assert_eq!(s.ttfb_p90_ms[29], Some(190.0));
        assert_eq!(s.ttfb_p90_ms[0], None);

        let non_finite = vec![
            TrafficRecord {
                ts: 4990.0,
                backend: Some("A".into()),
                is_error: false,
                ttfb_ms: Some(f64::NAN),
                duration_ms: None,
                bytes_in: 0,
                bytes_out: 0,
            },
            TrafficRecord {
                ts: 4990.0,
                backend: Some("A".into()),
                is_error: false,
                ttfb_ms: Some(f64::INFINITY),
                duration_ms: None,
                bytes_in: 0,
                bytes_out: 0,
            },
        ];
        let sn = summarize_series(&non_finite, now);
        assert_eq!(sn.requests[59], 2);
        assert_eq!(sn.ttfb_p90_ms[59], None);
    }
}
