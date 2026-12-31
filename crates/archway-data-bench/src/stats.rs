//! Order statistics over retained trial samples.
use serde::Serialize;
use std::time::Instant;

/// Summary of every retained sample (milliseconds). Nothing is discarded.
#[derive(Debug, Clone, Serialize)]
pub struct Stats {
    pub trials: usize,
    pub samples_ms: Vec<f64>,
    pub median_ms: f64,
    /// Nearest-rank 95th percentile (with 5 trials this is the maximum).
    pub p95_ms: f64,
    pub min_ms: f64,
    pub max_ms: f64,
    /// Unrounded median, used for ratios (ratios are computed before rounding).
    #[serde(skip)]
    pub exact_median_ms: f64,
}

impl Stats {
    pub fn from_samples(samples: Vec<f64>) -> Self {
        assert!(!samples.is_empty(), "a benchmark needs at least one trial");
        let mut sorted = samples.clone();
        sorted.sort_by(f64::total_cmp);
        let n = sorted.len();
        let median = if n % 2 == 1 {
            sorted[n / 2]
        } else {
            (sorted[n / 2 - 1] + sorted[n / 2]) / 2.0
        };
        let rank = ((0.95 * n as f64).ceil() as usize).clamp(1, n);
        Self {
            trials: n,
            samples_ms: samples.iter().map(|v| round3(*v)).collect(),
            median_ms: round3(median),
            p95_ms: round3(sorted[rank - 1]),
            min_ms: round3(sorted[0]),
            max_ms: round3(sorted[n - 1]),
            exact_median_ms: median,
        }
    }
}

/// `baseline / candidate` on unrounded medians, with an honest verdict.
#[derive(Debug, Clone, Serialize)]
pub struct Speedup {
    pub baseline: String,
    pub candidate: String,
    /// Computed from unrounded medians, then rounded to 3 decimals. `null` when either
    /// median is zero (below timer resolution).
    pub ratio: Option<f64>,
    /// `faster` (>= 1.05x), `flat` (0.95x..1.05x), `slower` (< 0.95x) or `unresolved`
    /// (a zero-duration median; no ratio can be claimed).
    pub verdict: &'static str,
}

impl Speedup {
    pub fn new(baseline: &str, base: &Stats, candidate: &str, cand: &Stats) -> Self {
        let (b, c) = (base.exact_median_ms, cand.exact_median_ms);
        let ratio = (b > 0.0 && c > 0.0)
            .then_some(b / c)
            .filter(|r| r.is_finite());
        Self {
            baseline: baseline.into(),
            candidate: candidate.into(),
            ratio: ratio.map(round3),
            verdict: match ratio {
                None => "unresolved",
                Some(r) if r >= 1.05 => "faster",
                Some(r) if r > 0.95 => "flat",
                Some(_) => "slower",
            },
        }
    }
}

pub fn round3(v: f64) -> f64 {
    (v * 1000.0).round() / 1000.0
}

pub fn ms_since(t0: Instant) -> f64 {
    t0.elapsed().as_secs_f64() * 1000.0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn order_statistics_keep_every_sample() {
        let s = Stats::from_samples(vec![5.0, 1.0, 3.0, 2.0, 4.0]);
        assert_eq!(
            (s.median_ms, s.p95_ms, s.min_ms, s.max_ms),
            (3.0, 5.0, 1.0, 5.0)
        );
        assert_eq!(s.samples_ms, [5.0, 1.0, 3.0, 2.0, 4.0]);
        assert_eq!(Stats::from_samples(vec![1.0, 3.0]).median_ms, 2.0);
        let base = Stats::from_samples(vec![10.0]);
        assert_eq!(
            Speedup::new("a", &base, "b", &Stats::from_samples(vec![2.0])).verdict,
            "faster"
        );
        assert_eq!(
            Speedup::new("a", &base, "b", &Stats::from_samples(vec![10.2])).verdict,
            "flat"
        );
        assert_eq!(
            Speedup::new("a", &base, "b", &Stats::from_samples(vec![20.0])).verdict,
            "slower"
        );
        // Ratios use unrounded medians: 0.0004 / 0.0002 is 2x, not 0/0.
        let tiny = Speedup::new(
            "a",
            &Stats::from_samples(vec![0.0004]),
            "b",
            &Stats::from_samples(vec![0.0002]),
        );
        assert_eq!((tiny.ratio, tiny.verdict), (Some(2.0), "faster"));
        let zero = Speedup::new("a", &base, "b", &Stats::from_samples(vec![0.0]));
        assert_eq!((zero.ratio, zero.verdict), (None, "unresolved"));
    }
}
