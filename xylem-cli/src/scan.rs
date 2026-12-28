//! Scan decisions from finished, equally spaced buckets.
use crate::thresholds::T95;
use std::collections::BTreeMap;

pub type Block = BTreeMap<i32, u64>;
const T99: [f64; 14] = [
    63.657, 9.925, 5.841, 4.604, 4.032, 3.707, 3.499, 3.355, 3.250, 3.169, 3.055, 2.947, 2.845,
    2.750,
];

// Widen for lag-one correlation, correcting its bias in short series.
fn width(mut values: Vec<f64>, time_ss: Option<f64>, live: bool) -> (f64, f64) {
    let n = values.len() as f64;
    let mean = values.iter().sum::<f64>() / n;
    values.iter_mut().for_each(|v| *v -= mean);
    let ss = values.iter().map(|v| v * v).sum::<f64>();
    let mut a = 0.0;
    if ss > 0.0 {
        a = values.windows(2).map(|w| w[0] * w[1]).sum::<f64>() / ss;
    }
    a = (a + (1.0 + 4.0 * a) / n).clamp(0.0, 0.95);
    let factor = (1.0 + a) / (1.0 - a);
    // Keep each rule's rounding at the boundaries of the t table.
    let effective = time_ss.map_or(n / factor, |_| n * (1.0 - a) / (1.0 + a));
    let df = (effective - 2.0).max(1.0);
    let i = T95.iter().rposition(|&(d, _)| d <= df).unwrap();
    let t = if live { T99[i] } else { T95[i].1 };
    let half = match time_ss {
        Some(x) => t * (ss / (n - 2.0) * factor / x).sqrt(),
        None => t * (ss / (n * (n - 1.0))).sqrt() * factor.sqrt(),
    };
    (mean, half)
}

/// Theil–Sen slope and half-width. Finished outcomes retain their 95% interval.
pub fn growth(bins: &[(f64, f64)], live: bool) -> (f64, f64) {
    let mut slopes = Vec::new();
    for (j, &(t, b)) in bins.iter().enumerate() {
        for &(s, a) in &bins[..j] {
            slopes.push((b - a) / (t - s));
        }
    }
    slopes.sort_unstable_by(f64::total_cmp);
    let slope = (slopes[slopes.len() / 2] + slopes[(slopes.len() - 1) / 2]) / 2.0;
    let n = bins.len() as f64;
    let mean = bins.iter().map(|b| b.0).sum::<f64>() / n;
    let ss = bins.iter().map(|b| (b.0 - mean).powi(2)).sum::<f64>();
    let residuals = bins.iter().map(|&(t, b)| b - slope * t).collect();
    (slope, width(residuals, Some(ss), live).1)
}

/// Mean tail share across blocks, inverted at 1% in log space.
pub fn interval(blocks: &[Block]) -> Option<[f64; 3]> {
    let totals: Vec<u64> = blocks.iter().map(|h| h.values().sum()).collect();
    if totals.contains(&0) {
        return None;
    }
    let mut above = totals.clone();
    let first = blocks.iter().flat_map(Block::keys).min()? - 1;
    let last = *blocks.iter().flat_map(Block::keys).max()?;
    let mut band = Vec::new();
    for k in first..=last {
        let mut shares = Vec::with_capacity(blocks.len());
        for (i, h) in blocks.iter().enumerate() {
            above[i] -= h.get(&k).copied().unwrap_or_default();
            shares.push(above[i] as f64 / totals[i] as f64);
        }
        let (v, h) = width(shares, None, true);
        band.push([v, v - h, v + h]);
    }
    Some([0, 1, 2].map(|col| {
        let j = if col == 2 {
            band.iter().rposition(|v| v[col] >= 0.01).unwrap()
        } else {
            band.iter().position(|v| v[col] <= 0.01).unwrap() - 1
        };
        let (a, b) = (band[j][col], band[j + 1][col]);
        1.01_f64.powf(first as f64 + j as f64 + (a - 0.01) / (a - b))
    }))
}

#[derive(Default)]
pub struct Look {
    pub p99: Option<[f64; 3]>,
    pub over: bool,
    pub below: bool,
    pub reached: bool,
    pub decisions: Vec<serde_json::Value>,
}

impl Look {
    pub fn next_reason(&self, role: &str) -> &'static str {
        if self.over {
            "Over"
        } else if role == "confirm" && !self.below {
            "Undecided"
        } else {
            "Held"
        }
    }

    pub fn decide(
        &mut self,
        bins: &[(f64, f64)],
        blocks: &[Block],
        config: &crate::config::ProfileConfig,
        probe: bool,
        confirm: bool,
        cap: bool,
    ) -> bool {
        let limit = config.outcome.as_ref().unwrap().max_backlog_growth;
        let accuracy = config.scan.as_ref().unwrap().accuracy.unwrap();
        let (s, h) = growth(bins, true);
        self.over = s - h > limit;
        self.p99 = interval(blocks);
        let within = |[q, l, u]: [f64; 3]| l >= (1.0 - accuracy) * q && u <= (1.0 + accuracy) * q;
        self.reached = !probe && !self.over && blocks.len() >= 4 && self.p99.is_some_and(within);
        self.below = s + h < limit;
        let holds = probe && self.below;
        // Measure the proposed limit for the full window unless it overloads.
        let accurate = self.reached && !confirm;
        let text = match () {
            _ if self.over => "Backlog growth above limit",
            _ if cap && self.reached => "Duration cap, accuracy reached",
            _ if cap => "Duration cap, accuracy not reached",
            _ if holds => "Backlog growth below limit",
            _ if accurate => "Accuracy reached",
            _ => "Continue measuring",
        };
        let at = config.stats.bucket_duration.as_secs_f64() * bins.len() as f64;
        self.decisions.push(serde_json::json!({"at_secs":at, "text":format!("{text}. Growth interval [{:.5}, {:.5}].",s-h,s+h)}));
        self.over || holds || accurate || cap
    }
}

#[derive(Default)]
pub struct Search {
    pub role: &'static str,
    pub share: Option<f64>,
    pub low: f64,
    high: f64,
    upwards: bool,
    pub limit_found: bool,
    pub invalid_confirmation: bool,
    pub affected: Option<bool>,
    order: Vec<f64>,
    points: Vec<(f64, Option<f64>)>,
    halves: Vec<Option<[f64; 3]>>,
    over_rates: Vec<f64>,
}

impl Search {
    pub fn new(search: bool) -> Self {
        let role = if search { "search" } else { "curve" };
        Self { role, ..Self::default() }
    }

    fn propose_limit(&mut self) -> f64 {
        while self.over_rates.contains(&self.low) {
            self.low *= 0.97;
        }
        self.low
    }

    pub fn advance(&mut self, rate: f64, look: &Look, seed: u64, invalid: bool) -> Option<f64> {
        if self.role == "confirm" && invalid {
            self.invalid_confirmation = true;
            // A live overload can still rule a rate out if there's a low to try.
            // An invalid load can never show that a rate holds.
            if !look.over || self.low == 0.0 {
                return None;
            }
        }
        let (q, over) = (look.p99, look.over);
        if over {
            self.over_rates.push(rate);
        }
        if self.role == "search" {
            *(if over { &mut self.high } else { &mut self.low }) = rate;
            if self.high == 0.0 {
                return Some(rate * if self.upwards { 1.1 } else { 2.0 });
            }
            if self.high > 1.03 * self.low {
                return Some((self.high + self.low) / 2.0);
            }
            self.role = "confirm";
            return Some(self.high);
        }
        if self.share.is_none() {
            // First or second confirmation of high
            if !over && !look.below {
                self.high = rate * 1.03;
                return Some(self.high);
            }
            if !over {
                let over_rates = std::mem::take(&mut self.over_rates);
                *self = Self {
                    over_rates,
                    invalid_confirmation: self.invalid_confirmation,
                    ..Self::new(true)
                };
                self.low = rate;
                self.upwards = true;
                return Some(rate * 1.1);
            }
            if self.points.is_empty() {
                self.share = Some(1.0);
                return Some(self.propose_limit());
            }
            self.limit_found = true;
            self.order = vec![0.1, 0.2, 0.3, 0.4, 0.6, 0.7, 0.8, 0.9, 0.95];
            self.order
                .sort_by_key(|s| xylem_core::seed::derive_seed(seed, &format!("curve/{s}")));
            self.order.insert(self.order.iter().position(|&s| s == 0.1).unwrap(), 0.5);
        } else {
            let share = self.share.unwrap();
            if share == 1.0 && (over || !look.below) {
                if over {
                    self.high = rate;
                }
                self.low *= 0.97;
                return Some(self.propose_limit());
            }
            if share == 0.5 {
                self.halves.push(q);
                let bands = self.halves.iter().flatten();
                let apart = bands.clone().any(|a| bands.clone().any(|b| a[1] > b[2]));
                self.affected = (apart || bands.count() == 3).then_some(apart);
                if self.halves.len() == 3 {
                    return None;
                }
            }
            if self.role != "repeat" {
                self.points.push((share, q.map(|v| v[0])));
            }
            if !self.limit_found {
                if share == 1.0 {
                    self.role = "curve";
                    self.share = Some(0.5);
                    return Some(rate / 2.0);
                }
                self.role = "confirm";
                self.share = None;
                return Some(self.high);
            }
        }
        let share = self.order.pop().or_else(|| self.middle()).unwrap_or(0.5);
        self.role = if share == 0.5 { "repeat" } else { "curve" };
        self.share = Some(share);
        Some(self.low * share)
    }

    fn middle(&mut self) -> Option<f64> {
        if self.points.len() >= 14 {
            return None;
        }
        self.points.sort_by(|a, b| a.0.total_cmp(&b.0));
        self.points
            .windows(2)
            .filter_map(|pair| {
                let [(a, Some(x)), (b, Some(y))] = pair else {
                    return None;
                };
                let ratio = (x / y).max(y / x);
                (ratio > 1.5).then_some((ratio, (a + b) / 2.0))
            })
            .max_by(|a, b| a.0.total_cmp(&b.0))
            .map(|p| p.1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn python_interval_and_growth() {
        // rule_on_runs.interval and interval2.growth with rule_on_runs.T.
        let expected = [
            [
                10.88440226841381,
                10.882053310508617,
                10.886235075855733,
                0.0393333333333333,
                0.0019752313408911933,
            ],
            [
                10.885997115417133,
                10.884416937740994,
                10.887439016296838,
                0.0337046783625731,
                0.5027699862772638,
            ],
            [
                10.887516506993643,
                10.886113359583723,
                10.88882670541436,
                0.03100000000000014,
                0.013980287741916897,
            ],
        ];
        for m in 1..=3_u64 {
            let mut blocks = vec![];
            let mut bins = vec![];
            for i in 0..6 << m {
                blocks.push(Block::from([
                    (150, 9800),
                    (240, 110 + i * i % 11 * m),
                    (280, 90 + i % 4 * m),
                ]));
                let y = 2.0 + i as f64 * 0.031 + ((i / 3) % 5 * m) as f64 * 0.025;
                bins.push((i as f64, y));
            }
            let [q, lo, hi] = interval(&blocks).unwrap();
            let (s, h) = growth(&bins, true);
            println!("{m}  p99 {q} [{lo}, {hi}]  growth {s} ± {h}");
            for (actual, want) in [q, lo, hi, s, h].into_iter().zip(expected[m as usize - 1]) {
                assert!((actual / want - 1.0).abs() < 1e-6, "{actual} vs {want}");
            }
            blocks[0].clear();
            assert_eq!(interval(&blocks), None);
        }
        // rule_on_runs.interval gets df just below 9 for these centred values.
        let mut r = vec![15, 18, 0, 7, 1, 0, -1, 0, -3, 0, -5, 0, -9, 0, -11, 0, -12];
        r.resize(24, 0);
        let (_, h) = width(r.into_iter().map(f64::from).collect(), None, true);
        assert!((h - 6.60306088442915).abs() < 1e-12);
    }

    fn probe(plan: &mut Search, rate: f64, over: bool, q: f64) -> Option<f64> {
        let look = Look {
            over,
            below: !over,
            p99: Some([q, q * 0.98, q * 1.02]),
            ..Look::default()
        };
        plan.advance(rate, &look, 7, false)
    }

    #[test]
    fn undecided_low_retreats_without_replacing_high() {
        let mut p = Search { low: 100.0, ..Search::new(true) };
        assert_eq!(probe(&mut p, 102.0, true, 1.0), Some(102.0));
        assert_eq!(probe(&mut p, 102.0, true, 1.0), Some(100.0));
        assert_eq!(p.advance(100.0, &Look::default(), 7, false), Some(97.0));
        assert_eq!((p.role, p.share, p.limit_found), ("confirm", Some(1.0), false));
        assert_eq!(probe(&mut p, 97.0, false, 1.0), Some(48.5));
        assert_eq!(probe(&mut p, 48.5, false, 1.0), Some(102.0));
        probe(&mut p, 102.0, true, 1.0);
        assert_eq!((p.limit_found, p.low), (true, 97.0));
    }

    #[test]
    fn undecided_high_retries_above_the_same_low_on_either_check() {
        for second in [false, true] {
            let mut p = Search { low: 100.0, ..Search::new(true) };
            assert_eq!(probe(&mut p, 102.0, true, 1.0), Some(102.0));
            if second {
                assert_eq!(probe(&mut p, 102.0, true, 1.0), Some(100.0));
                assert_eq!(probe(&mut p, 100.0, false, 1.0), Some(50.0));
                assert_eq!(probe(&mut p, 50.0, false, 1.0), Some(102.0));
            }
            let higher = 102.0 * 1.03;
            assert_eq!(p.advance(102.0, &Look::default(), 7, false), Some(higher));
            assert_eq!((p.role, p.share, p.low, p.limit_found), ("confirm", None, 100.0, false));
            let next = probe(&mut p, higher, true, 1.0);
            assert_eq!(p.limit_found, second);
            if !second {
                assert_eq!(next, Some(100.0));
                assert_eq!(p.high, higher);
            }
        }
    }

    #[test]
    fn invalid_high_cannot_restart_the_search_on_either_check() {
        for second in [false, true] {
            let mut p = Search { low: 100.0, ..Search::new(true) };
            assert_eq!(probe(&mut p, 102.0, true, 1.0), Some(102.0));
            if second {
                assert_eq!(probe(&mut p, 102.0, true, 1.0), Some(100.0));
                assert_eq!(probe(&mut p, 100.0, false, 1.0), Some(50.0));
                assert_eq!(probe(&mut p, 50.0, false, 1.0), Some(102.0));
            }
            let below = Look { below: true, ..Look::default() };
            let next = p.advance(102.0, &below, 7, true);
            assert_eq!(
                (next, p.role, p.low, p.invalid_confirmation),
                (None, "confirm", 100.0, true)
            );
            assert!(!p.limit_found);
        }
    }

    #[test]
    fn invalid_high_without_a_low_cannot_propose_a_rate() {
        for over in [false, true] {
            let mut p = Search { role: "confirm", ..Search::default() };
            let look = Look { over, ..Look::default() };
            assert_eq!(p.advance(102.0, &look, 7, true), None);
            assert!(p.invalid_confirmation && !p.limit_found);
        }
    }

    #[test]
    fn invalid_low_cannot_start_the_curve() {
        let mut p = Search { low: 100.0, ..Search::new(true) };
        assert_eq!(probe(&mut p, 102.0, true, 1.0), Some(102.0));
        assert_eq!(probe(&mut p, 102.0, true, 1.0), Some(100.0));
        let below = Look { below: true, ..Look::default() };
        assert_eq!(p.advance(100.0, &below, 7, true), None);
        assert!(p.invalid_confirmation && !p.limit_found && p.points.is_empty());
    }

    #[test]
    fn invalid_confirmation_survives_a_later_valid_restart() {
        let mut p = Search { low: 100.0, ..Search::new(true) };
        assert_eq!(probe(&mut p, 102.0, true, 1.0), Some(102.0));
        assert_eq!(probe(&mut p, 102.0, true, 1.0), Some(100.0));
        let over = Look { over: true, ..Look::default() };
        assert_eq!(p.advance(100.0, &over, 7, true), Some(97.0));
        assert_eq!(probe(&mut p, 97.0, false, 1.0), Some(48.5));
        assert_eq!(probe(&mut p, 48.5, false, 1.0), Some(100.0));
        assert_eq!(probe(&mut p, 100.0, false, 1.0), Some(100.0 * 1.1));
        assert!(p.invalid_confirmation);
    }

    #[test]
    fn high_must_be_over_on_both_sides_of_the_first_half_load() {
        for second in [false, true] {
            let mut p = Search::new(true);
            let mut x = 50.0;
            while p.role == "search" {
                x = probe(&mut p, x, x > 100.0, 1.0).unwrap();
            }
            let high = x;
            assert!(high > 100.0 && high <= 103.0);
            if second {
                let limit = probe(&mut p, high, true, 1.0).unwrap();
                let half = probe(&mut p, limit, false, 1.0).unwrap();
                assert_eq!(half, limit * 0.5);
                assert_eq!(probe(&mut p, half, false, 1.0), Some(high));
            }
            assert!(!p.limit_found);
            assert_eq!(probe(&mut p, high, false, 1.0), Some(high * 1.1));
            assert_eq!((p.role, p.low), ("search", high));
            assert!(p.points.is_empty() && p.halves.is_empty());
        }
    }

    #[test]
    fn previously_over_proposed_rate_is_skipped_after_search_restart() {
        let mut p = Search::new(true);
        probe(&mut p, 1_040_000.0, false, 1.0);
        probe(&mut p, 1_060_000.0, false, 1.0);
        assert_eq!(probe(&mut p, 1_080_000.0, true, 1.0), Some(1_080_000.0));
        assert_eq!(probe(&mut p, 1_080_000.0, true, 1.0), Some(1_060_000.0));
        assert_eq!(probe(&mut p, 1_060_000.0, true, 1.0), Some(1_028_200.0));
        assert_eq!(probe(&mut p, 1_028_200.0, false, 1.0), Some(514_100.0));
        assert_eq!(probe(&mut p, 514_100.0, false, 1.0), Some(1_060_000.0));
        assert_eq!(probe(&mut p, 1_060_000.0, false, 1.0), Some(1_166_000.0));
        assert_eq!(probe(&mut p, 1_166_000.0, true, 1.0), Some(1_113_000.0));
        assert_eq!(probe(&mut p, 1_113_000.0, true, 1.0), Some(1_086_500.0));
        assert_eq!(probe(&mut p, 1_086_500.0, true, 1.0), Some(1_086_500.0));
        assert_eq!(probe(&mut p, 1_086_500.0, true, 1.0), Some(1_028_200.0));
        assert_eq!((p.role, p.share), ("confirm", Some(1.0)));
        assert_eq!(probe(&mut p, 1_028_200.0, false, 1.0), Some(514_100.0));
        assert_eq!(probe(&mut p, 514_100.0, false, 1.0), Some(1_086_500.0));
        probe(&mut p, 1_086_500.0, true, 1.0);
        assert_eq!((p.limit_found, p.low), (true, 1_028_200.0));
    }

    #[test]
    fn a_low_rate_hiccup_does_not_bound_the_search() {
        let mut p = Search::new(true);
        let hiccup = probe(&mut p, 50.0, false, 1.0).unwrap();
        assert_eq!(hiccup, 100.0);
        let mut rate = probe(&mut p, hiccup, true, 1.0).unwrap();
        while !p.limit_found {
            rate = probe(&mut p, rate, rate > 1_000.0, 1.0).unwrap();
        }
        assert_ne!(p.low, hiccup);
        assert!(p.low <= 1_000.0 && p.low * 1.03 >= 1_000.0);
    }

    #[test]
    fn confirmation_retreat_repeats_and_steepest_midpoints() {
        for invalid in [false, true] {
            let mut p = Search::new(true);
            let mut rate = 100.0;
            while p.role == "search" {
                rate = probe(&mut p, rate, rate > 100.0, 1.0).unwrap();
            }
            assert_eq!(probe(&mut p, rate, true, 1.0), Some(100.0));
            let over = Look { over: true, ..Look::default() };
            assert_eq!(p.advance(100.0, &over, 7, invalid), Some(97.0));
            assert_eq!(probe(&mut p, 97.0, false, 10.0), Some(48.5));
            assert_eq!(probe(&mut p, 48.5, false, 1.0), Some(100.0));
            let mut job = probe(&mut p, 100.0, true, 1.0);
            let mut order = vec![];
            while let Some(x) = job {
                let share = p.share.unwrap();
                order.push(share);
                job = probe(&mut p, x, false, if share == 0.5 { 2.0 } else { 1.0 });
            }
            assert_eq!((p.limit_found, p.invalid_confirmation), (true, invalid));
            assert_eq!(p.affected, Some(true));
            assert_eq!(p.points.len(), 14);
            assert!(order.windows(2).any(|s| s == [0.1, 0.5]));
            assert_eq!(&order[10..], &[0.975, 0.9875, 0.99375, 0.5]);
        }
    }
}
