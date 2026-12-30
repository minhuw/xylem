//! Scan decisions from finished, equally spaced buckets.
use crate::output::Outcome;
use crate::thresholds::T95;
use std::collections::BTreeMap;
use std::time::Duration;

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

/// The live look and the finished load can cover different windows. Some
/// outcomes also take precedence over the timeout and cap checks.
#[derive(Clone, Copy)]
pub struct Measurement<'a> {
    pub look: &'a Look,
    pub outcome: &'a Outcome,
    pub timed_out: u64,
    pub cap_blocked: bool,
    pub shortened: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Action {
    Held,
    Undecided,
    Over,
    Capped,
    Retry,
    Stop(&'static str),
}

impl Action {
    fn reason(self) -> &'static str {
        match self {
            Self::Held => "Held",
            Self::Undecided => "Undecided",
            Self::Over => "Over",
            Self::Capped => "Over (cap-blocked sends)",
            Self::Retry => "Invalid. Retry at full duration",
            Self::Stop(reason) => reason,
        }
    }
}

impl Look {
    fn live_action(&self, role: &str) -> Action {
        if self.over {
            Action::Over
        } else if role == "confirm" && !self.below {
            Action::Undecided
        } else {
            Action::Held
        }
    }

    /// The live signal alone, before the load finishes.
    pub fn next_reason(&self, role: &str) -> &'static str {
        self.live_action(role).reason()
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
    last_restart: Option<f64>,
    pub limit_found: bool,
    pub invalid_confirmation: bool,
    revoked: bool,
    pub retry: bool,
    pub affected: Option<bool>,
    order: Vec<f64>,
    points: Vec<(f64, Option<f64>)>,
    halves: Vec<Option<[f64; 3]>>,
    over_rates: Vec<f64>,
    refinements: Vec<(f64, f64)>,
    epoch_start: usize,
}

impl Search {
    pub fn new(search: bool) -> Self {
        let role = if search { "search" } else { "curve" };
        Self { role, ..Self::default() }
    }

    fn narrow_gap(&self) -> Option<f64> {
        let gap = (self.high - self.low) / self.low;
        (self.low > 0.0 && gap > 0.0 && gap <= 0.03).then_some(gap)
    }

    fn clear_curve(&mut self) {
        self.share = None;
        self.points.clear();
        self.halves.clear();
        self.affected = None;
        self.order.clear();
    }

    fn bisect(&mut self) -> Result<Option<f64>, &'static str> {
        if self.role == "confirm" {
            // A conflicting probe and full load can lead straight back to
            // the same widened bracket, e.g. after skipping a past overload.
            let bounds = (self.low, self.high);
            if self.refinements.contains(&bounds) {
                return Err("The search repeated the same unresolved bracket.");
            }
            // Each new refinement must remove at least a quarter of the
            // tightest width since restart. Compare the ratio so scaling a
            // subnormal width cannot round the cutoff up.
            let width = self.high - self.low;
            if self.refinements[self.epoch_start..].iter().any(|&(low, high)| {
                let previous = high - low;
                (self.low <= low && self.high >= high)
                    || width >= previous
                    || width / previous > 0.75
            }) {
                return Err("The search failed to narrow the bracket.");
            }
            self.refinements.push(bounds);
            self.clear_curve();
            self.role = "search";
        }
        let mid = self.low + (self.high - self.low) / 2.0;
        if !(self.low < mid && mid < self.high) {
            return Err("The search cannot bisect the bracket further.");
        }
        Ok(Some(mid))
    }

    fn step(rate: f64, factor: f64) -> Result<f64, &'static str> {
        let next = rate * factor;
        if !next.is_finite() || next <= 0.0 || next == rate {
            return Err("The search cannot advance the rate further.");
        }
        Ok(next)
    }

    fn propose_limit(&self, mut rate: f64) -> Result<Option<f64>, &'static str> {
        while self.over_rates.contains(&rate) {
            rate = Self::step(rate, 0.97)?;
        }
        Ok(Some(rate))
    }

    pub fn cap(&self, duration: Duration) -> Duration {
        if self.role == "search" && !self.retry {
            duration / 4
        } else {
            duration
        }
    }

    /// Returns `(low, high, (high - low) / low)` only for a confirmed limit.
    pub fn confirmed_bracket(&self) -> Option<(f64, f64, f64)> {
        if !self.limit_found || self.invalid_confirmation || self.revoked || self.retry {
            return None;
        }
        self.narrow_gap().map(|gap| (self.low, self.high, gap))
    }

    pub fn limit_confirmed(&self) -> bool {
        self.confirmed_bracket().is_some()
    }

    fn action(&self, m: &Measurement<'_>) -> Action {
        let invalid = if self.role == "confirm" {
            Action::Stop("The confirmation was invalid.")
        } else {
            Action::Stop("The load was invalid.")
        };
        match (m.outcome.name.as_str(), m.outcome.reason.as_str()) {
            ("fault", _) => Action::Stop("The load reported a fault."),
            ("invalid", "client idle time") => Action::Stop("Client idle time too low."),
            ("invalid", "client idle time not measured") => {
                Action::Stop("Client idle time not measured.")
            }
            _ if m.timed_out > 0 => Action::Stop("Requests timed out."),
            ("invalid", "window too short" | "backlog not measured") => {
                // An incomplete window can still rule a rate out. Without
                // negative evidence, only a longer measurement can help.
                if self.role == "confirm" && self.low == 0.0 {
                    invalid
                } else if m.cap_blocked {
                    Action::Capped
                } else if m.look.over {
                    Action::Over
                } else if m.shortened && !self.retry {
                    Action::Retry
                } else {
                    invalid
                }
            }
            ("invalid", _) => invalid,
            _ if m.cap_blocked => Action::Capped,
            ("over" | "failed", _) => Action::Over,
            _ if m.look.over => Action::Stop("Live overload disagreed with the finished outcome."),
            _ => m.look.live_action(self.role),
        }
    }

    /// Only a completed curve returns Ok(None). An inconclusive load can also
    /// stop a scan after the limit has been found.
    pub fn advance(
        &mut self,
        rate: f64,
        seed: u64,
        m: Measurement<'_>,
    ) -> Result<Option<(f64, &'static str)>, &'static str> {
        let action = self.action(&m);
        let invalid = m.outcome.name == "invalid";
        self.invalid_confirmation |= self.role == "confirm" && invalid;
        self.retry = action == Action::Retry;
        if let Action::Stop(reason) = action {
            self.revoked = true;
            return Err(reason);
        }
        if self.retry {
            return Ok(Some((rate, action.reason())));
        }
        self.revoked |=
            action == Action::Capped && matches!(m.outcome.name.as_str(), "good" | "undecided");
        let q = if invalid { None } else { m.look.p99 };
        let next = self.next_rate(rate, seed, q, action)?;
        Ok(next.map(|next| (next, action.reason())))
    }

    fn next_rate(
        &mut self,
        rate: f64,
        seed: u64,
        q: Option<[f64; 3]>,
        action: Action,
    ) -> Result<Option<f64>, &'static str> {
        let over = matches!(action, Action::Over | Action::Capped);
        if over {
            self.revoked |= self.share.is_some_and(|s| s < 1.0);
            self.over_rates.push(rate);
        }
        if self.role == "search" {
            *(if over { &mut self.high } else { &mut self.low }) = rate;
            if self.high == 0.0 {
                let factor = if self.last_restart.is_some() {
                    1.1
                } else {
                    2.0
                };
                return Ok(Some(Self::step(rate, factor)?));
            }
            if self.narrow_gap().is_none() {
                return self.bisect();
            }
            self.role = "confirm";
            return Ok(Some(self.high));
        }
        if self.share.is_none() {
            // First or second confirmation of high
            if !over {
                self.clear_curve();
                if action == Action::Undecided {
                    return Ok(Some(Self::step(rate, 1.03)?));
                }
                // Reopening again requires a rise of at least half the 3% tolerance.
                if self.last_restart.is_some_and(|previous| (rate - previous) / previous < 0.015) {
                    return Err("The search cannot advance the rate further.");
                }
                let next = Self::step(rate, 1.1)?;
                self.last_restart = Some(rate);
                self.epoch_start = self.refinements.len();
                self.role = "search";
                self.low = rate;
                self.high = 0.0;
                return Ok(Some(next));
            }
            if rate != self.high {
                self.clear_curve();
                self.high = rate;
            }
            if self.narrow_gap().is_none() {
                return self.bisect();
            }
            if self.points.is_empty() {
                self.share = Some(1.0);
                return self.propose_limit(self.low);
            }
            self.limit_found = true;
            self.order = vec![0.1, 0.2, 0.3, 0.4, 0.6, 0.7, 0.8, 0.9, 0.95];
            self.order
                .sort_by_key(|s| xylem_core::seed::derive_seed(seed, &format!("curve/{s}")));
            self.order.insert(self.order.iter().position(|&s| s == 0.1).unwrap(), 0.5);
        } else {
            let share = self.share.unwrap();
            if share == 1.0 {
                if over {
                    self.high = rate;
                }
                if action != Action::Held {
                    return self.propose_limit(Self::step(rate, 0.97)?);
                }
                // A retreat or historical skip is only a proposal until held.
                let changed = rate != self.low;
                self.low = rate;
                if self.narrow_gap().is_none() {
                    return self.bisect();
                }
                if changed {
                    // Rounding can leave a retreat within 3%. Check high afresh.
                    self.clear_curve();
                    return Ok(Some(self.high));
                }
            }
            if share == 0.5 {
                self.halves.push(q);
                let bands = self.halves.iter().flatten();
                let apart = bands.clone().any(|a| bands.clone().any(|b| a[1] > b[2]));
                self.affected = (apart || bands.count() == 3).then_some(apart);
                if self.halves.len() == 3 {
                    return Ok(None);
                }
            }
            if self.role != "repeat" {
                self.points.push((share, q.map(|v| v[0])));
            }
            if !self.limit_found {
                if share == 1.0 {
                    self.role = "curve";
                    self.share = Some(0.5);
                    return Ok(Some(rate / 2.0));
                }
                self.role = "confirm";
                self.share = None;
                return Ok(Some(self.high));
            }
        }
        let share = self.order.pop().or_else(|| self.middle()).unwrap_or(0.5);
        self.role = if share == 0.5 { "repeat" } else { "curve" };
        self.share = Some(share);
        Ok(Some(self.low * share))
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

    fn outcome(name: &str, reason: &str) -> Outcome {
        Outcome {
            name: name.into(),
            reason: reason.into(),
            observed: None,
            limit: None,
            backlog_growth: vec![],
        }
    }

    fn measured<'a>(look: &'a Look, outcome: &'a Outcome) -> Measurement<'a> {
        Measurement {
            look,
            outcome,
            timed_out: 0,
            cap_blocked: false,
            shortened: false,
        }
    }

    fn probe(plan: &mut Search, rate: f64, over: bool, q: f64) -> Option<f64> {
        let look = Look {
            over,
            below: !over,
            p99: Some([q, q * 0.98, q * 1.02]),
            ..Look::default()
        };
        let result = outcome(if over { "over" } else { "good" }, "");
        plan.advance(rate, 7, measured(&look, &result)).unwrap().map(|(rate, _)| rate)
    }

    fn first_high_low_and_half(p: &mut Search, low: f64, high: f64) {
        assert_eq!((p.role, p.share, p.low, p.high), ("confirm", None, low, high));
        assert!(p.points.is_empty() && p.halves.is_empty() && p.order.is_empty());
        assert_eq!(p.affected, None);
        assert_eq!(probe(p, high, true, 1.0), Some(low));
        assert_eq!(probe(p, low, false, 1.0), Some(low / 2.0));
        assert_eq!(probe(p, low / 2.0, false, 1.0), Some(high));
        assert!(!p.limit_found && p.confirmed_bracket().is_none());
    }

    #[test]
    fn confirmation_uses_the_relative_gap_including_the_exact_boundary() {
        let mut p = Search { low: 100.0, ..Search::new(true) };
        assert_eq!(probe(&mut p, 103.0, true, 1.0), Some(103.0));
        first_high_low_and_half(&mut p, 100.0, 103.0);
        probe(&mut p, 103.0, true, 1.0);
        assert_eq!(p.confirmed_bracket(), Some((100.0, 103.0, 0.03)));
        assert!(p.limit_confirmed());

        // 1.03 * low rounds to high here, but the reported gap exceeds 3%.
        let mut p = Search { low: 1.0, ..Search::new(true) };
        let mid = probe(&mut p, 1.03, true, 1.0).unwrap();
        assert!(1.0 < mid && mid < 1.03);
        assert_eq!(p.role, "search");
    }

    #[test]
    fn undecided_low_retreats_without_replacing_high() {
        let mut p = Search { low: 100.0, ..Search::new(true) };
        assert_eq!(probe(&mut p, 102.0, true, 1.0), Some(102.0));
        assert_eq!(probe(&mut p, 102.0, true, 1.0), Some(100.0));
        let result = outcome("undecided", "");
        assert_eq!(
            p.advance(100.0, 7, measured(&Look::default(), &result)),
            Ok(Some((97.0, "Undecided")))
        );
        assert_eq!((p.role, p.share, p.limit_found), ("confirm", Some(1.0), false));
        assert_eq!((p.low, p.high), (100.0, 102.0));
        assert_eq!(probe(&mut p, 97.0, false, 1.0), Some(99.5));
        assert_eq!((p.role, p.share, p.limit_found), ("search", None, false));
        assert_eq!(probe(&mut p, 99.5, false, 1.0), Some(102.0));
        first_high_low_and_half(&mut p, 99.5, 102.0);
        probe(&mut p, 102.0, true, 1.0);
        assert_eq!(p.confirmed_bracket(), Some((99.5, 102.0, 2.5 / 99.5)));
    }

    fn checking_high(second: bool) -> Search {
        let mut p = Search { low: 100.0, ..Search::new(true) };
        assert_eq!(probe(&mut p, 102.0, true, 1.0), Some(102.0));
        if second {
            first_high_low_and_half(&mut p, 100.0, 102.0);
        }
        p
    }

    #[test]
    fn finished_over_or_failed_bounds_both_high_checks_but_live_over_alone_stops() {
        for (second, over) in [(false, true), (false, false), (true, true), (true, false)] {
            for (name, negative) in
                [("good", false), ("undecided", false), ("over", true), ("failed", true)]
            {
                let result = outcome(name, "");
                let look = Look { over, below: !over, ..Look::default() };
                let m = measured(&look, &result);
                let mut search = Search::new(true);
                let search_step = search.advance(102.0, 7, m);
                let mut p = checking_high(second);
                let check = p.advance(102.0, 7, m);
                if negative {
                    assert_eq!(search_step, Ok(Some((51.0, "Over"))));
                    assert_eq!((search.low, search.high), (0.0, 102.0));
                    let (next, why) = check.unwrap().unwrap();
                    assert_eq!((why, p.low, p.limit_found), ("Over", 100.0, second));
                    assert_eq!(next, 100.0 * p.share.unwrap());
                } else if over {
                    let conflict = Err("Live overload disagreed with the finished outcome.");
                    assert_eq!(search_step, conflict);
                    assert_eq!(check, conflict);
                    assert_eq!((search.low, search.high), (0.0, 0.0));
                    assert_eq!((p.low, p.share, p.limit_found), (100.0, None, false));
                } else {
                    assert_eq!(search_step, Ok(Some((204.0, "Held"))));
                    assert_eq!(check, Ok(Some((102.0 * 1.1, "Held"))));
                }
                assert_eq!((look.over, look.below, result.name.as_str()), (over, !over, name));
            }
        }
    }

    #[test]
    fn masked_timeout_stops_even_with_a_cap_and_a_cap_alone_bounds_search() {
        for (reason, over) in [
            ("window too short", false),
            ("window too short", true),
            ("backlog not measured", false),
            ("backlog not measured", true),
        ] {
            let invalid = outcome("invalid", reason);
            let look = Look { over, below: !over, ..Look::default() };
            for (timed_out, cap_blocked) in [(1, false), (1, true), (0, true)] {
                let mut p = Search::new(true);
                let m = Measurement {
                    timed_out,
                    cap_blocked,
                    shortened: true,
                    ..measured(&look, &invalid)
                };
                let next = p.advance(100.0, 7, m);
                if timed_out > 0 {
                    assert_eq!(next, Err("Requests timed out."));
                    assert_eq!(p.high, 0.0);
                } else {
                    assert_eq!(next, Ok(Some((50.0, "Over (cap-blocked sends)"))));
                    assert_eq!(p.high, 100.0);
                }
                assert_eq!(p.low, 0.0);
                assert!(!p.retry && !p.invalid_confirmation);
            }
        }
        // A hidden worker cap still bounds a high, without confirming a
        // limit against an otherwise non-negative finished outcome.
        for name in ["good", "undecided"] {
            let mut p = checking_high(true);
            let result = outcome(name, "");
            let below = Look { below: true, ..Look::default() };
            let m = Measurement {
                cap_blocked: true,
                ..measured(&below, &result)
            };
            let (_, reason) = p.advance(102.0, 7, m).unwrap().unwrap();
            assert_eq!(reason, "Over (cap-blocked sends)");
            assert!(p.limit_found && !p.limit_confirmed());
        }
    }

    #[test]
    fn invalid_nonconfirmation_retries_once_without_consuming_a_curve_point() {
        let look = Look {
            below: true,
            p99: Some([10.0, 9.0, 11.0]),
            ..Look::default()
        };
        for (role, share, found) in [
            ("search", None, false),
            ("curve", Some(0.5), false),
            ("curve", Some(0.8), true),
            ("repeat", Some(0.5), true),
        ] {
            let mut p = Search {
                role,
                share,
                low: 100.0,
                high: 102.0,
                limit_found: found,
                ..Search::default()
            };
            let rate = share.map_or(101.0, |s| 100.0 * s);
            let invalid = outcome("invalid", "backlog not measured");
            let m = Measurement {
                shortened: true,
                ..measured(&look, &invalid)
            };
            assert_eq!(p.advance(rate, 7, m), Ok(Some((rate, "Invalid. Retry at full duration"))));
            assert_eq!((p.role, p.share, p.limit_found), (role, share, found));
            assert!(p.retry && !p.limit_confirmed());
            assert_eq!(p.cap(Duration::from_secs(192)), Duration::from_secs(192));
            // Even a second short report cannot schedule another retry.
            assert_eq!(p.advance(rate, 7, m), Err("The load was invalid."));
            assert!(!p.retry && !p.limit_confirmed());
            assert_eq!((p.low, p.high), (100.0, 102.0));
            assert!(p.points.is_empty() && p.halves.is_empty() && p.affected.is_none());
        }
    }

    #[test]
    fn inconclusive_stops_are_not_curve_completion() {
        for (name, reason, over, cap_blocked, timed_out, stop) in [
            ("invalid", "window too short", false, false, 0, "The load was invalid."),
            ("invalid", "CPU wait", true, true, 0, "The load was invalid."),
            ("invalid", "client idle time", true, true, 1, "Client idle time too low."),
            (
                "invalid",
                "client idle time not measured",
                false,
                true,
                0,
                "Client idle time not measured.",
            ),
            ("fault", "error replies", true, true, 1, "The load reported a fault."),
            ("over", "cap-blocked sends", false, true, 1, "Requests timed out."),
            ("good", "", true, false, 0, "Live overload disagreed with the finished outcome."),
        ] {
            let mut p = Search {
                role: "curve",
                share: Some(0.8),
                low: 100.0,
                high: 102.0,
                limit_found: true,
                ..Search::default()
            };
            assert!(p.limit_confirmed());
            let result = outcome(name, reason);
            let look = Look { over, below: !over, ..Look::default() };
            let m = Measurement {
                timed_out,
                cap_blocked,
                ..measured(&look, &result)
            };
            assert_eq!(p.advance(80.0, 7, m), Err(stop));
            assert!(p.limit_found && !p.limit_confirmed() && !p.invalid_confirmation);
            assert!(p.points.is_empty());
        }
    }

    #[test]
    fn a_recovered_confirmation_stays_invalid_but_only_valid_halves_count() {
        let mut p = checking_high(false);
        let result = outcome("invalid", "window too short");
        let look = Look {
            below: true,
            p99: Some([20.0, 19.0, 21.0]),
            ..Look::default()
        };
        let m = Measurement {
            shortened: true,
            ..measured(&look, &result)
        };
        assert_eq!(p.advance(102.0, 7, m), Ok(Some((102.0, "Invalid. Retry at full duration"))));
        assert!(p.invalid_confirmation);
        assert_eq!(probe(&mut p, 102.0, true, 1.0), Some(100.0));
        assert_eq!(probe(&mut p, 100.0, false, 1.0), Some(50.0));
        assert_eq!(p.advance(50.0, 7, m), Ok(Some((50.0, "Invalid. Retry at full duration"))));
        assert_eq!(probe(&mut p, 50.0, false, 1.0), Some(102.0));
        let mut next = probe(&mut p, 102.0, true, 1.0);
        assert!(p.limit_found && p.invalid_confirmation && !p.limit_confirmed());
        while let Some(rate) = next {
            next = probe(&mut p, rate, false, 1.0);
        }
        assert_eq!(p.affected, Some(false));
        assert_eq!(p.points.len(), 11);
    }

    #[test]
    fn masked_cap_excludes_invalid_p99_from_midpoints_and_half_comparisons() {
        let mut p = Search {
            role: "curve",
            share: Some(0.5),
            low: 100.0,
            high: 102.0,
            limit_found: true,
            points: vec![(1.0, Some(1.0))],
            halves: vec![Some([1.0, 0.9, 1.1])],
            ..Search::default()
        };
        assert!(p.limit_confirmed());
        let look = Look {
            below: true,
            p99: Some([20.0, 19.0, 21.0]),
            ..Look::default()
        };
        let invalid = outcome("invalid", "backlog not measured");
        let m = Measurement {
            cap_blocked: true,
            ..measured(&look, &invalid)
        };
        assert_eq!(p.advance(50.0, 7, m), Ok(Some((50.0, "Over (cap-blocked sends)"))));
        assert!(!p.limit_confirmed());
        assert_eq!(p.middle(), None);
        assert_eq!(p.affected, None);
        assert_eq!(probe(&mut p, 50.0, false, 1.0), None);
        assert_eq!(p.affected, None);
        assert_eq!(look.p99, Some([20.0, 19.0, 21.0]));
    }

    #[test]
    fn sublimit_failures_revoke_confirmation_across_restarts_and_repeats() {
        let below = Look { below: true, ..Look::default() };
        for name in ["over", "failed"] {
            let result = outcome(name, "");
            let m = measured(&below, &result);
            for restart in [false, true] {
                let mut p = checking_high(false);
                assert_eq!(probe(&mut p, 102.0, true, 1.0), Some(100.0));
                assert_eq!(probe(&mut p, 100.0, false, 1.0), Some(50.0));
                assert_eq!(p.advance(50.0, 7, m), Ok(Some((102.0, "Over"))));
                let mut rate = probe(&mut p, 102.0, !restart, 1.0).unwrap();
                while !p.limit_found {
                    rate = probe(&mut p, rate, rate > 110.0, 1.0).unwrap();
                }
                assert!(!p.invalid_confirmation && !p.limit_confirmed());
            }
            for (role, share) in [("curve", 0.95), ("repeat", 0.5)] {
                let mut p = Search {
                    role,
                    share: Some(share),
                    low: 100.0,
                    high: 102.0,
                    limit_found: true,
                    ..Search::default()
                };
                assert!(p.limit_confirmed());
                assert_eq!(p.advance(100.0 * share, 7, m), Ok(Some((50.0, "Over"))));
                assert!(p.limit_found && !p.limit_confirmed() && !p.invalid_confirmation);
            }
        }
    }

    #[test]
    fn undecided_high_retries_above_the_same_low_on_either_check() {
        for (second, capped) in [(false, false), (true, false), (false, true), (true, true)] {
            let mut p = checking_high(second);
            let higher = 102.0 * 1.03;
            let result = outcome("undecided", "");
            assert_eq!(
                p.advance(102.0, 7, measured(&Look::default(), &result)),
                Ok(Some((higher, "Undecided")))
            );
            assert_eq!((p.role, p.share, p.low, p.limit_found), ("confirm", None, 100.0, false));
            assert_eq!(p.high, 102.0);
            assert!(p.points.is_empty() && p.halves.is_empty());
            let result = outcome(if capped { "good" } else { "over" }, "");
            let look = Look::default();
            let m = Measurement {
                cap_blocked: capped,
                ..measured(&look, &result)
            };
            let mid = 100.0 + (higher - 100.0) / 2.0;
            let why = if capped {
                "Over (cap-blocked sends)"
            } else {
                "Over"
            };
            assert_eq!(p.advance(higher, 7, m), Ok(Some((mid, why))));
            assert_eq!((p.role, p.high, p.limit_found), ("search", higher, false));
            assert_eq!(probe(&mut p, mid, true, 1.0), Some(mid));
            first_high_low_and_half(&mut p, 100.0, mid);
            probe(&mut p, mid, true, 1.0);
            assert_eq!((p.limit_found, p.low, p.revoked), (true, 100.0, capped));
            assert_eq!(
                p.confirmed_bracket(),
                (!capped).then_some((100.0, mid, (mid - 100.0) / 100.0))
            );
            assert_eq!((p.points.len(), p.halves.len()), (2, 1));
        }
    }

    #[test]
    fn invalid_high_cannot_restart_the_search_on_either_check() {
        for second in [false, true] {
            let mut p = checking_high(second);
            let below = Look { below: true, ..Look::default() };
            let invalid = outcome("invalid", "CPU wait");
            assert_eq!(
                p.advance(102.0, 7, measured(&below, &invalid)),
                Err("The confirmation was invalid.")
            );
            assert_eq!((p.role, p.low, p.invalid_confirmation), ("confirm", 100.0, true));
            assert!(!p.limit_found);
        }
    }

    #[test]
    fn invalid_high_without_a_low_cannot_propose_a_rate() {
        for (over, cap_blocked) in [(false, false), (true, false), (false, true)] {
            let mut p = Search { role: "confirm", ..Search::default() };
            let look = Look { over, ..Look::default() };
            let invalid = outcome("invalid", "window too short");
            let m = Measurement { cap_blocked, ..measured(&look, &invalid) };
            assert_eq!(p.advance(102.0, 7, m), Err("The confirmation was invalid."));
            assert!(p.invalid_confirmation && !p.limit_found);
        }
    }

    #[test]
    fn invalid_low_cannot_start_the_curve() {
        let mut p = Search { low: 100.0, ..Search::new(true) };
        assert_eq!(probe(&mut p, 102.0, true, 1.0), Some(102.0));
        assert_eq!(probe(&mut p, 102.0, true, 1.0), Some(100.0));
        let below = Look { below: true, ..Look::default() };
        let invalid = outcome("invalid", "backlog not measured");
        assert_eq!(
            p.advance(100.0, 7, measured(&below, &invalid)),
            Err("The confirmation was invalid.")
        );
        assert!(p.invalid_confirmation && !p.limit_found && p.points.is_empty());
    }

    #[test]
    fn invalid_confirmation_survives_a_later_valid_restart() {
        let mut p = Search { low: 100.0, ..Search::new(true) };
        assert_eq!(probe(&mut p, 102.0, true, 1.0), Some(102.0));
        assert_eq!(probe(&mut p, 102.0, true, 1.0), Some(100.0));
        let over = Look { over: true, ..Look::default() };
        let invalid = outcome("invalid", "window too short");
        assert_eq!(p.advance(100.0, 7, measured(&over, &invalid)), Ok(Some((97.0, "Over"))));
        assert_eq!(probe(&mut p, 97.0, false, 1.0), Some(98.5));
        assert_eq!(probe(&mut p, 98.5, false, 1.0), Some(100.0));
        first_high_low_and_half(&mut p, 98.5, 100.0);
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
    fn a_lower_restart_after_a_historical_skip_stops_on_load_16() {
        let mut p = Search::new(true);
        let mut rate = 100.0;
        for load in 1..16 {
            let threshold = if p.role == "search" { 100.0 } else { 103.0 };
            rate = probe(&mut p, rate, rate > threshold, 1.0).unwrap();
            if load == 9 {
                assert_eq!(p.last_restart, Some(101.5625));
                assert_eq!(rate, 101.5625 * 1.1);
            }
        }
        assert_eq!(p.refinements, [(98.515625, 104.1015625)]);
        assert_eq!((p.role, p.share, rate), ("confirm", None, 101.30859375));
        let held = Look { below: true, ..Look::default() };
        assert_eq!(
            p.advance(rate, 7, measured(&held, &outcome("good", ""))),
            Err("The search cannot advance the rate further.")
        );
        assert_eq!((p.role, p.last_restart, p.epoch_start), ("confirm", Some(101.5625), 0));
        assert!(!p.limit_found && !p.limit_confirmed() && p.confirmed_bracket().is_none());
    }

    #[test]
    fn a_restart_accepts_exactly_one_and_a_half_percent_but_no_less() {
        let held = Look { below: true, ..Look::default() };
        for rate in [101.5_f64.next_down(), 101.5] {
            let mut p = Search {
                low: 100.0,
                last_restart: Some(100.0),
                refinements: vec![(97.0, 103.0)],
                ..Search::new(true)
            };
            assert_eq!(probe(&mut p, rate, true, 1.0), Some(rate));
            let next = p.advance(rate, 7, measured(&held, &outcome("good", "")));
            if rate == 101.5 {
                assert_eq!(next, Ok(Some((rate * 1.1, "Held"))));
                assert_eq!((p.role, p.last_restart, p.epoch_start), ("search", Some(rate), 1));
            } else {
                assert_eq!(next, Err("The search cannot advance the rate further."));
                assert_eq!((p.role, p.last_restart, p.epoch_start), ("confirm", Some(100.0), 0));
            }
            assert!(!p.limit_found && p.confirmed_bracket().is_none());
        }
    }

    #[test]
    fn two_bisections_of_a_ten_percent_step_allow_repeated_restarts() {
        let mut p = checking_high(false);
        let mut upper = 102.0;
        for _ in 0..2 {
            let next = probe(&mut p, upper, false, 1.0).unwrap();
            assert_eq!(next, upper * 1.1);
            assert_eq!(p.last_restart, Some(upper));
            let mid = probe(&mut p, next, true, 1.0).unwrap();
            let high = probe(&mut p, mid, true, 1.0).unwrap();
            assert!(((high - upper) / upper - 0.025).abs() < f64::EPSILON);
            assert_eq!(probe(&mut p, high, true, 1.0), Some(high));
            upper = high;
        }
        let next = probe(&mut p, upper, false, 1.0).unwrap();
        assert_eq!(p.last_restart, Some(upper));
        assert_eq!(probe(&mut p, next, false, 1.0), Some(next * 1.1));
    }

    #[test]
    fn previously_over_proposed_rate_is_skipped_after_search_restart() {
        let mut p = Search::new(true);
        probe(&mut p, 1_040_000.0, false, 1.0);
        probe(&mut p, 1_060_000.0, false, 1.0);
        assert_eq!(probe(&mut p, 1_080_000.0, true, 1.0), Some(1_080_000.0));
        assert_eq!(probe(&mut p, 1_080_000.0, true, 1.0), Some(1_060_000.0));
        assert_eq!(probe(&mut p, 1_060_000.0, true, 1.0), Some(1_028_200.0));
        assert_eq!(probe(&mut p, 1_028_200.0, false, 1.0), Some(1_044_100.0));
        assert_eq!(probe(&mut p, 1_044_100.0, false, 1.0), Some(1_060_000.0));
        first_high_low_and_half(&mut p, 1_044_100.0, 1_060_000.0);
        assert_eq!(probe(&mut p, 1_060_000.0, false, 1.0), Some(1_166_000.0));
        assert_eq!(p.epoch_start, 1);
        assert_eq!(probe(&mut p, 1_166_000.0, true, 1.0), Some(1_113_000.0));
        assert_eq!(probe(&mut p, 1_113_000.0, true, 1.0), Some(1_086_500.0));
        assert_eq!(probe(&mut p, 1_086_500.0, true, 1.0), Some(1_086_500.0));
        assert_eq!(probe(&mut p, 1_086_500.0, true, 1.0), Some(1_028_200.0));
        assert_eq!((p.role, p.share), ("confirm", Some(1.0)));
        assert_eq!(probe(&mut p, 1_028_200.0, false, 1.0), Some(1_057_350.0));
        assert_eq!(probe(&mut p, 1_057_350.0, false, 1.0), Some(1_086_500.0));
        first_high_low_and_half(&mut p, 1_057_350.0, 1_086_500.0);
        probe(&mut p, 1_086_500.0, true, 1.0);
        assert_eq!((p.limit_confirmed(), p.low), (true, 1_057_350.0));
    }

    fn probe_over_then_undecided_high(p: &mut Search, rate: f64) -> f64 {
        assert_eq!(probe(p, rate, true, 1.0), Some(rate));
        let higher = rate * 1.03;
        let undecided = outcome("undecided", "");
        assert_eq!(
            p.advance(rate, 7, measured(&Look::default(), &undecided)),
            Ok(Some((higher, "Undecided")))
        );
        higher
    }

    #[test]
    fn a_rising_high_at_the_same_low_stops_refinement() {
        let mut p = Search { low: 100.0, ..Search::new(true) };
        let first = probe_over_then_undecided_high(&mut p, 101.5625);
        let mid = probe(&mut p, first, true, 1.0).unwrap();
        assert_eq!(mid, 102.3046875);
        let second = probe_over_then_undecided_high(&mut p, mid);
        assert!(second > first);
        assert_eq!(
            p.advance(second, 7, measured(&Look::default(), &outcome("over", ""))),
            Err("The search failed to narrow the bracket.")
        );
        assert!(!p.limit_found && p.confirmed_bracket().is_none());
    }

    fn stopped_search(
        mut rate: f64,
        last: usize,
        signal: impl Fn(f64, &str) -> (bool, bool),
    ) -> Search {
        let mut p = Search::new(true);
        let load = |p: &mut Search, rate| {
            let (below, over) = signal(rate, p.role);
            let look = Look { below, over, ..Look::default() };
            let name = if look.over {
                "over"
            } else if look.below {
                "good"
            } else {
                "undecided"
            };
            p.advance(rate, 7, measured(&look, &outcome(name, "")))
        };
        for _ in 1..last {
            rate = load(&mut p, rate).unwrap().unwrap().0;
        }
        assert_eq!(load(&mut p, rate), Err("The search failed to narrow the bracket."));
        assert_eq!(rate, if p.share.is_none() { p.high } else { p.low });
        assert!(!p.limit_found && !p.limit_confirmed() && p.confirmed_bracket().is_none());
        assert!(p.points.is_empty() && p.halves.is_empty());
        p
    }

    #[test]
    fn a_falling_low_at_the_same_high_stops_on_load_14() {
        let p = stopped_search(103.0, 14, |rate, _| (rate < 98.5, rate > 102.5));
        assert_eq!(p.refinements, [(101.390625 * 0.97, 103.0)]);
        assert!(p.low < p.refinements[0].0);
        assert_eq!(p.high, 103.0);
    }

    #[test]
    fn a_stationary_undecided_band_stops_on_load_18() {
        let p = stopped_search(103.0, 18, |rate, _| (rate < 95.1, rate > 102.5));
        let first = 101.390625 * 0.97 * 0.97 * 0.97;
        assert_eq!(p.refinements, [(first, 103.0)]);
        assert_eq!((p.role, p.share, p.high), ("confirm", Some(1.0), 103.0));
        assert!(p.low > first && 103.0 - p.low > 0.75 * (103.0 - first));
    }

    #[test]
    fn disagreeing_probe_and_confirmation_stop_on_load_17() {
        let p = stopped_search(100.0, 17, |rate, role| {
            let threshold = if role == "search" { 100.0 } else { 108.0 };
            (rate <= 100.0, rate > threshold)
        });
        let first = 101.5625 * 1.03 * 1.03 * 1.03;
        assert_eq!(p.refinements, [(100.0, first)]);
        assert_eq!((p.role, p.share, p.low), ("confirm", None, 100.0));
        assert!(p.high < first && p.high - 100.0 > 0.75 * (first - 100.0));
    }

    #[test]
    fn a_shift_to_a_wider_bracket_stops_on_load_6() {
        let mut p = checking_high(false);
        let look = Look::default();
        let undecided = outcome("undecided", "");
        let m = measured(&look, &undecided);
        assert_eq!(probe(&mut p, 102.0, true, 1.0), Some(100.0));
        assert_eq!(p.advance(100.0, 7, m), Ok(Some((97.0, "Undecided"))));
        assert_eq!(probe(&mut p, 97.0, false, 1.0), Some(99.5));
        assert_eq!(probe(&mut p, 99.5, false, 1.0), Some(102.0));
        let higher = 102.0 * 1.03;
        assert_eq!(p.advance(102.0, 7, m), Ok(Some((higher, "Undecided"))));
        // This shift used to be accepted until both ends widened on load 10.
        assert_eq!(
            p.advance(higher, 7, measured(&look, &outcome("over", ""))),
            Err("The search failed to narrow the bracket.")
        );
        assert_eq!(p.refinements, [(97.0, 102.0)]);
        assert_eq!((p.low, p.high), (99.5, higher));
        assert!(!p.limit_found && p.confirmed_bracket().is_none());
    }

    #[test]
    fn widening_both_ends_after_a_valid_shift_stops_on_load_14() {
        let mut p = checking_high(false);
        let look = Look::default();
        let undecided = outcome("undecided", "");
        let m = measured(&look, &undecided);
        assert_eq!(probe(&mut p, 102.0, true, 1.0), Some(100.0));
        assert_eq!(p.advance(100.0, 7, m), Ok(Some((97.0, "Undecided"))));
        let first = 97.0 * 0.97;
        assert_eq!(p.advance(97.0, 7, m), Ok(Some((first, "Undecided"))));
        let mid = probe(&mut p, first, false, 1.0).unwrap();
        let low = probe(&mut p, mid, false, 1.0).unwrap();
        assert_eq!(probe(&mut p, low, false, 1.0), Some(102.0));
        let higher = 102.0 * 1.03;
        assert_eq!(p.advance(102.0, 7, m), Ok(Some((higher, "Undecided"))));
        let mid = probe(&mut p, higher, true, 1.0).unwrap();
        assert_eq!(p.refinements, [(first, 102.0), (low, higher)]);
        assert_eq!(probe(&mut p, mid, true, 1.0), Some(mid));
        assert_eq!(probe(&mut p, mid, true, 1.0), Some(low));
        let mut lower = low;
        for _ in 0..3 {
            assert_eq!(p.advance(lower, 7, m), Ok(Some((lower * 0.97, "Undecided"))));
            lower *= 0.97;
        }
        let held = Look { below: true, ..Look::default() };
        assert_eq!(
            p.advance(lower, 7, measured(&held, &outcome("good", ""))),
            Err("The search failed to narrow the bracket.")
        );
        assert!(p.low < first && p.high > 102.0);
        assert!(!p.limit_found && p.confirmed_bracket().is_none());
    }

    fn retry_high_after_two_bisections(p: &mut Search, first: f64) -> f64 {
        let mid = probe(p, first, true, 1.0).unwrap();
        let mid = probe(p, mid, true, 1.0).unwrap();
        probe_over_then_undecided_high(p, mid)
    }

    #[test]
    fn a_slightly_tighter_high_can_still_fall_short() {
        let mut p = Search { low: 100.0, ..Search::new(true) };
        let first = probe_over_then_undecided_high(&mut p, 103.0);
        let second = retry_high_after_two_bisections(&mut p, first);
        // The width drops from 6.09 to 4.568175, just above 4.5675.
        assert!(second < first && second - 100.0 > 0.75 * (first - 100.0));
        assert_eq!(
            p.advance(second, 7, measured(&Look::default(), &outcome("over", ""))),
            Err("The search failed to narrow the bracket.")
        );
        assert!(!p.limit_found && p.confirmed_bracket().is_none());
    }

    #[test]
    fn a_tighter_high_at_the_same_low_can_still_confirm() {
        let mut p = Search { low: 100.0, ..Search::new(true) };
        let retry = probe_over_then_undecided_high(&mut p, 103.0);
        let first = retry * 1.03;
        let undecided = outcome("undecided", "");
        assert_eq!(
            p.advance(retry, 7, measured(&Look::default(), &undecided)),
            Ok(Some((first, "Undecided")))
        );
        let second = retry_high_after_two_bisections(&mut p, first);
        assert!(second - 100.0 <= 0.75 * (first - 100.0));
        let high = probe(&mut p, second, true, 1.0).unwrap();
        assert!(100.0 < high && high < second);
        assert_eq!(probe(&mut p, high, true, 1.0), Some(high));
        first_high_low_and_half(&mut p, 100.0, high);
        probe(&mut p, high, true, 1.0);
        assert!(p.limit_confirmed());
    }

    #[test]
    fn refinement_requires_a_quarter_of_the_tightest_width_since_restart() {
        let refine = |high, epoch_start| {
            let mut p = Search {
                role: "confirm",
                low: 100.0,
                high,
                refinements: vec![(100.0, 112.0), (100.0, 108.0)],
                epoch_start,
                ..Search::default()
            };
            p.bisect()
        };
        assert_eq!(refine(106.0, 0), Ok(Some(103.0)));
        assert_eq!(refine(106.0_f64.next_up(), 0), Err("The search failed to narrow the bracket."));
        assert_eq!(refine(110.0, 2), Ok(Some(105.0)));
        assert_eq!(refine(108.0, 2), Err("The search repeated the same unresolved bracket."));
    }

    #[test]
    fn shifted_subnormal_widths_must_strictly_decrease() {
        let u = f64::from_bits(1);
        // Three quarters of 2u rounds back to 2u, and 3.75u rounds to 4u.
        for (old, new) in [(2.0, 2.0), (5.0, 4.0)] {
            let mut p = Search {
                role: "confirm",
                low: 20.0 * u,
                high: (20.0 + new) * u,
                refinements: vec![(10.0 * u, (10.0 + old) * u)],
                ..Search::default()
            };
            assert_eq!(p.bisect(), Err("The search failed to narrow the bracket."));
        }
    }

    #[test]
    fn conflicting_history_cannot_loop_or_complete_the_curve() {
        let mut p = Search {
            low: 100.0,
            over_rates: vec![100.0],
            ..Search::new(true)
        };
        assert_eq!(probe(&mut p, 103.0, true, 1.0), Some(103.0));
        assert_eq!(probe(&mut p, 103.0, true, 1.0), Some(97.0));
        assert_eq!(probe(&mut p, 97.0, false, 1.0), Some(100.0));
        assert_eq!(probe(&mut p, 100.0, false, 1.0), Some(103.0));
        assert_eq!(probe(&mut p, 103.0, true, 1.0), Some(97.0));
        let held = Look { below: true, ..Look::default() };
        assert_eq!(
            p.advance(97.0, 7, measured(&held, &outcome("good", ""))),
            Err("The search repeated the same unresolved bracket.")
        );
        assert!(!p.limit_found && p.confirmed_bracket().is_none());

        let mut p = Search::new(true);
        assert_eq!(
            p.advance(f64::from_bits(1), 7, measured(&held, &outcome("over", ""))),
            Err("The search cannot bisect the bracket further.")
        );
        assert!(!p.limit_found);
    }

    #[test]
    fn a_subnormal_retreat_needs_two_fresh_upper_checks() {
        let mut p = Search::new(true);
        let (low, high) = (f64::from_bits(48), f64::from_bits(49));
        let mut rate = high;
        for _ in 0..8 {
            rate = probe(&mut p, rate, rate > high, 1.0).unwrap();
        }
        assert_eq!((p.role, p.share, rate), ("confirm", None, f64::from_bits(50)));
        assert_eq!(probe(&mut p, rate, true, 1.0), Some(high));
        assert_eq!(probe(&mut p, high, true, 1.0), Some(low));
        assert_eq!(probe(&mut p, low, false, 1.0), Some(high));
        first_high_low_and_half(&mut p, low, high);
        assert_eq!((p.role, p.share), ("confirm", None));
        probe(&mut p, high, true, 1.0);
        assert_eq!(p.confirmed_bracket(), Some((low, high, 1.0 / 48.0)));
    }

    #[test]
    fn rate_steps_must_progress_even_when_skipping_past_overloads() {
        let tiny = f64::from_bits(1);
        let mut p = checking_high(false);
        p.over_rates.extend([100.0, 97.0, tiny]);
        assert_eq!(probe(&mut p, 102.0, true, 1.0), Some(97.0 * 0.97));
        assert_eq!(p.low, 100.0);
        assert_eq!(p.propose_limit(tiny), Err("The search cannot advance the rate further."));
        assert_eq!(Search::step(f64::MAX, 2.0), Err("The search cannot advance the rate further."));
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
            let result = outcome(if invalid { "invalid" } else { "over" }, "window too short");
            let m = Measurement {
                cap_blocked: true,
                ..measured(&over, &result)
            };
            assert_eq!(p.advance(100.0, 7, m), Ok(Some((97.0, "Over (cap-blocked sends)"))));
            assert_eq!(probe(&mut p, 97.0, false, 10.0), Some(98.5));
            assert_eq!(probe(&mut p, 98.5, true, 1.0), Some(98.5));
            assert_eq!(probe(&mut p, 98.5, true, 1.0), Some(97.0));
            assert_eq!(probe(&mut p, 97.0, false, 10.0), Some(48.5));
            assert_eq!(probe(&mut p, 48.5, false, 1.0), Some(98.5));
            let mut job = probe(&mut p, 98.5, true, 1.0);
            assert_eq!(p.confirmed_bracket(), (!invalid).then_some((97.0, 98.5, 1.5 / 97.0)));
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
