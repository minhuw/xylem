//! Scan decisions from finished, equally spaced buckets.
use crate::output::Outcome;
use crate::thresholds::T95;
use std::collections::BTreeMap;
use std::time::Duration;
use xylem_core::threading::worker::ScanBucket;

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

/// Mean tail share across blocks, inverted for p50 and p99 in log space.
fn intervals(blocks: &[Block]) -> Option<[[f64; 3]; 2]> {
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
    Some([0.50, 0.01].map(|tail| {
        [0, 1, 2].map(|col| {
            let j = band.iter().position(|v| v[col] <= tail).unwrap() - 1;
            let (a, b) = (band[j][col], band[j + 1][col]);
            1.01_f64.powf(first as f64 + j as f64 + (a - tail) / (a - b))
        })
    }))
}

// Estimate the finished window check with the upper edge of each live p50 bin
// (microseconds). Rounding can make us continue a borderline confirmation.
fn window_too_short(blocks: &[Block], max_median_us: f64) -> bool {
    let mut shortest = i32::MAX;
    let mut sampled = 0;
    for block in blocks {
        // Use the upper middle sample on ties, as sample_percentiles does.
        let mut index = block.values().sum::<u64>() / 2;
        for (&bin, &count) in block {
            if index < count {
                shortest = shortest.min(bin);
                sampled += 1;
                break;
            }
            index -= count;
        }
    }
    sampled >= 3 && 1.01_f64.powi(shortest) > max_median_us
}

#[derive(Default)]
pub struct Operation {
    pub name: &'static str,
    blocks: Vec<Block>,
    pub p50: Option<[f64; 3]>,
    pub p99: Option<[f64; 3]>,
}

#[derive(Default)]
pub struct Look {
    pub p50: Option<[f64; 3]>,
    pub p99: Option<[f64; 3]>,
    pub operations: Vec<Operation>,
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
    pub duration: Duration,
    pub shortened: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum InvalidReason {
    IdleLow,
    IdleUnmeasured,
    IncompleteWindow,
    Other,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OutcomeKind {
    Good,
    Undecided,
    Over,
    Failed,
    Silent,
    Fault,
    Invalid(InvalidReason),
}

impl OutcomeKind {
    fn from_outcome(outcome: &Outcome) -> Self {
        match outcome.name.as_str() {
            "fault" if outcome.reason == "silent load connections" => Self::Silent,
            "fault" => Self::Fault,
            "over" => Self::Over,
            "failed" => Self::Failed,
            "good" => Self::Good,
            "undecided" => Self::Undecided,
            "invalid" => Self::Invalid(match outcome.reason.as_str() {
                "client idle time" => InvalidReason::IdleLow,
                "client idle time not measured" => InvalidReason::IdleUnmeasured,
                "window too short" | "backlog not measured" => InvalidReason::IncompleteWindow,
                _ => InvalidReason::Other,
            }),
            _ => Self::Invalid(InvalidReason::Other),
        }
    }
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
    fn is_over(self) -> bool {
        matches!(self, Self::Over | Self::Capped)
    }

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

    pub fn record_bucket(&mut self, blocks: &mut [Block], b: usize, bucket: &ScanBucket) {
        if self.operations.is_empty() {
            for &name in bucket.operations {
                self.operations.push(Operation {
                    name,
                    blocks: vec![Block::new(); blocks.len()],
                    ..Operation::default()
                });
            }
        }
        for (i, histogram) in bucket.histograms.iter().enumerate() {
            let mut operation = self.operations.get_mut(i);
            for h in histogram.iter_recorded() {
                let us = h.value_iterated_to().max(1) as f64 / 1000.0;
                let bin = us.log(1.01).ceil() as i32;
                *blocks[b].entry(bin).or_default() += h.count_at_value();
                if let Some(op) = &mut operation {
                    *op.blocks[b].entry(bin).or_default() += h.count_at_value();
                }
            }
        }
    }

    fn update_intervals(&mut self, blocks: &[Block]) {
        let bands = |blocks: &[Block]| intervals(blocks).map_or([None; 2], |pair| pair.map(Some));
        [self.p50, self.p99] = bands(blocks);
        // A faster worker can already have filled blocks beyond this prefix.
        for op in &mut self.operations {
            [op.p50, op.p99] = bands(&op.blocks[..blocks.len()]);
        }
    }

    fn precision(&mut self, blocks: &[Block], accuracy: f64) -> bool {
        self.update_intervals(blocks);
        let precise = |[q, l, u]: [f64; 3]| l >= (1.0 - accuracy) * q && u <= (1.0 + accuracy) * q;
        if self.operations.is_empty() {
            self.p99.is_some_and(precise)
        } else {
            self.operations.iter().all(|op| op.p99.is_some_and(precise))
        }
    }

    pub fn decide(
        &mut self,
        bins: &[(f64, f64)],
        blocks: &[Block],
        config: &crate::config::ProfileConfig,
        plan: &Search,
        cap: bool,
        cap_blocked: bool,
    ) -> bool {
        let scan = config.scan.as_ref().unwrap();
        let listed = scan.rates.is_some();
        let navigation = plan.role == "search";
        let confirm = plan.role == "confirm";
        let probe = navigation || confirm && plan.share.is_none();
        let k = bins.len();
        let width = config.stats.bucket_duration;
        let due = if listed {
            // The last block in the prefix can still be partial.
            let duration = config.experiment.duration.unwrap();
            let total = (duration.as_nanos() / width.as_nanos()) as usize;
            [total / 8, total / 4, total / 2, total].contains(&k)
        } else if plan.retry || plan.role == "overload_repeat" {
            cap
        } else if navigation {
            cap_blocked || k >= 3
        } else if confirm {
            matches!(k, 15 | 30 | 60)
        } else {
            matches!(k, 10 | 20 | 30)
        };
        if !due {
            return false;
        }
        let at = width.as_secs_f64() * k as f64;
        // The proposed limit has just one precision check, at the full window.
        let precise = !probe && (!confirm || cap) && self.precision(blocks, scan.accuracy.unwrap());
        let outcome = config.outcome.as_ref().unwrap();
        let mut record = |mut text: String, stop: bool| {
            // An early stop normally adds one bucket, which the finished
            // latency check excludes from the medians but counts in the duration.
            let extend = stop
                && !listed
                && confirm
                && !cap
                && window_too_short(
                    blocks,
                    (at + width.as_secs_f64()) * 1e6 * outcome.max_request_window_ratio,
                );
            if extend {
                text.push_str(" Window may be too short. Continue measuring.");
            }
            self.decisions.push(serde_json::json!({"at_secs": at, "text": text}));
            stop && !extend
        };
        if !listed && cap_blocked {
            // A blocked send is separate evidence from the growth interval.
            self.over = false;
            self.below = false;
            self.reached = false;
            return record(
                "Cap-blocked send observed. Awaiting the finished outcome.".into(),
                true,
            );
        }
        let limit = outcome.max_backlog_growth;
        let (s, h) = growth(bins, true);
        self.over = s - h > limit;
        self.below = s + h < limit;
        let holds = probe && k >= 5 && self.below;
        self.reached = precise && !self.over && !plan.retry;
        let text = match () {
            _ if self.over => "Backlog growth above limit",
            _ if holds => "Backlog growth below limit",
            _ if cap && probe => "Duration cap, growth undecided",
            _ if cap && self.reached => "Duration cap, accuracy reached",
            _ if cap => "Duration cap, accuracy not reached",
            _ if self.reached => "Accuracy reached",
            _ => "Continue measuring",
        };
        let text = format!("{text}. Growth interval [{:.5}, {:.5}].", s - h, s + h);
        let stop = record(text, self.over || holds || self.reached || cap);
        // Keep the deciding prefix's intervals even on a growth-only stop.
        if stop && (probe || confirm && !cap) {
            self.update_intervals(blocks);
        }
        stop
    }
}

const MAX_SEARCH_STEPS: usize = 30;
const MAX_CURVE_POINTS: usize = 14;

fn narrow_gap(low: f64, high: f64) -> Option<f64> {
    let gap = (high - low) / low;
    (low > 0.0 && gap > 0.0 && gap <= 0.03).then_some(gap)
}

// Navigation can revisit a rate or move past it. Keep both outcomes at the
// exact offered rate, and the p99 of the highest full hold for the curve.
#[derive(Default)]
struct Observations {
    held: Vec<f64>,
    over: Vec<f64>,
    full: Option<(f64, Option<f64>)>,
}

impl Observations {
    fn upper(&self, low: f64) -> Option<f64> {
        self.over.iter().copied().filter(|&r| r > low).min_by(f64::total_cmp)
    }

    fn bracket(&self) -> Option<(f64, f64, Option<f64>)> {
        let (low, p99) = self.full?;
        let high = self.upper(low)?;
        narrow_gap(low, high)?;
        Some((low, high, p99))
    }
}

#[derive(Default)]
pub struct Search {
    pub role: &'static str,
    pub share: Option<f64>,
    pub low: f64,
    high: f64,
    peak_hint: Option<f64>,
    check_carryover: bool,
    upwards: bool,
    search_steps: usize,
    pub limit_found: bool,
    revoked: bool,
    pub retry: bool,
    pub affected: Option<bool>,
    order: Vec<f64>,
    points: Vec<(f64, Option<f64>)>,
    pending_repeat: Option<(f64, f64)>, // offered rate and share
    overload_duration: Option<Duration>,
    halves: Vec<Option<[f64; 3]>>,
    observations: Observations,
}

impl Search {
    pub fn new(search: bool) -> Self {
        let role = if search { "search" } else { "curve" };
        Self { role, ..Self::default() }
    }

    pub fn start(&mut self, scan: &crate::config::ScanConfig) -> f64 {
        self.peak_hint = scan.peak_hint;
        self.check_carryover = scan.check_carryover;
        scan.peak_hint.map_or_else(|| scan.search_from.unwrap(), |peak| 0.90 * peak)
    }

    fn half_load_effect(&self) -> Option<bool> {
        const FACTOR: f64 = 1.05;
        let mut bands = self.halves.iter().flatten();
        let mut equivalent = bands.clone().count() == 3;
        while let Some(&[_, a_lo, a_hi]) = bands.next() {
            for &[_, b_lo, b_hi] in bands.clone() {
                if a_lo > FACTOR * b_hi || b_lo > FACTOR * a_hi {
                    return Some(true);
                }
                equivalent &= a_hi <= FACTOR * b_lo && b_hi <= FACTOR * a_lo;
            }
        }
        equivalent.then_some(false)
    }

    fn midpoint(low: f64, high: f64) -> Result<f64, &'static str> {
        let mid = low + (high - low) / 2.0;
        if !(low < mid && mid < high) {
            return Err("The search cannot bisect the bracket further.");
        }
        Ok(mid)
    }

    fn step(rate: f64, factor: f64) -> Result<f64, &'static str> {
        let next = rate * factor;
        if !next.is_finite() || next <= 0.0 || next == rate {
            return Err("The search cannot advance the rate further.");
        }
        Ok(next)
    }

    pub fn full_duration(&self, duration: Duration) -> Duration {
        // Only adaptive curve points and repeats have a share below 100%.
        if self.role == "overload_repeat" {
            self.overload_duration.unwrap()
        } else if self.share.is_some_and(|s| s < 1.0) {
            Duration::from_secs(30)
        } else {
            duration
        }
    }

    pub fn cap(&self, duration: Duration) -> Duration {
        if self.role == "search" && !self.retry {
            duration / 4
        } else {
            self.full_duration(duration)
        }
    }

    /// Returns `(low, high, (high - low) / low)` only for a confirmed limit.
    pub fn confirmed_bracket(&self) -> Option<(f64, f64, f64)> {
        if !self.limit_found || self.revoked || self.retry {
            return None;
        }
        narrow_gap(self.low, self.high).map(|gap| (self.low, self.high, gap))
    }

    /// Offered rates in the confirmed bracket that both held and overloaded.
    pub fn mixed_rates(&self) -> Vec<f64> {
        let Some((low, high, _)) = self.confirmed_bracket() else {
            return Vec::new();
        };
        let mut mixed: Vec<_> = self
            .observations
            .over
            .iter()
            .copied()
            .filter(|r| (low..=high).contains(r) && self.observations.held.contains(r))
            .collect();
        mixed.sort_unstable_by(f64::total_cmp);
        mixed.dedup();
        mixed
    }

    pub fn limit_confirmed(&self) -> bool {
        self.confirmed_bracket().is_some()
    }

    fn action(&self, kind: OutcomeKind, m: &Measurement<'_>) -> Action {
        let invalid = if self.role == "confirm" {
            Action::Stop("The confirmation was invalid.")
        } else {
            Action::Stop("The load was invalid.")
        };
        // Before the curve, a cap outweighs silence and invalid outcomes. Such a
        // load only steers: `observe` still takes an upper from a valid over.
        let steer = matches!(self.role, "search" | "confirm") && m.cap_blocked && m.timed_out == 0;
        match kind {
            OutcomeKind::Fault => Action::Stop("The load reported a fault."),
            _ if steer => Action::Capped,
            OutcomeKind::Silent => Action::Stop("The load reported a fault."),
            OutcomeKind::Invalid(InvalidReason::IdleLow) => {
                Action::Stop("Client idle time too low.")
            }
            OutcomeKind::Invalid(InvalidReason::IdleUnmeasured) => {
                Action::Stop("Client idle time not measured.")
            }
            _ if m.timed_out > 0 => Action::Stop("Requests timed out."),
            OutcomeKind::Invalid(InvalidReason::IncompleteWindow) => {
                // An incomplete window can still rule a rate out. Without
                // negative evidence, only a longer measurement can help.
                if m.cap_blocked {
                    Action::Capped
                } else if m.look.over {
                    Action::Over
                } else if m.shortened && !self.retry {
                    Action::Retry
                } else {
                    invalid
                }
            }
            OutcomeKind::Invalid(InvalidReason::Other) => invalid,
            _ if m.cap_blocked => Action::Capped,
            OutcomeKind::Over | OutcomeKind::Failed => Action::Over,
            _ if m.look.over => Action::Stop("Live overload disagreed with the finished outcome."),
            _ if self.share == Some(1.0) && kind != OutcomeKind::Good => Action::Undecided,
            OutcomeKind::Good | OutcomeKind::Undecided => m.look.live_action(self.role),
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
        let kind = OutcomeKind::from_outcome(m.outcome);
        let action = self.action(kind, &m);
        let invalid = matches!(kind, OutcomeKind::Invalid(_));
        self.retry = action == Action::Retry;
        if let Action::Stop(reason) = action {
            self.revoked = true;
            return Err(reason);
        }
        if self.retry {
            return Ok(Some((rate, action.reason())));
        }
        self.revoked |=
            action == Action::Capped && matches!(kind, OutcomeKind::Good | OutcomeKind::Undecided);
        let next = if self.limit_found {
            self.revoked |= action.is_over();
            if self.role != "overload_repeat" {
                self.record_curve(if invalid { None } else { m.look.p99 }, action.is_over());
            }
            // Leave a regular load in between, without splitting the 10% → 50% pair.
            let due = self.pending_repeat.is_some() && self.order.last() != Some(&0.5);
            if self.overload_duration.is_none()
                && self.points.len() < MAX_CURVE_POINTS
                && rate < self.low
                && matches!(kind, OutcomeKind::Over | OutcomeKind::Failed)
            {
                self.pending_repeat = Some((rate, self.share.unwrap()));
                self.overload_duration = Some(m.duration);
            }
            self.curve(due)
        } else {
            self.observe(rate, kind, action, m);
            Some(if let Some((low, high, p99)) = self.observations.bracket() {
                self.low = low;
                self.high = high;
                self.start_curve(seed, p99)
            } else {
                self.navigate(rate, action)?
            })
        };
        Ok(next.map(|next| (next, action.reason())))
    }

    // A masked cap or live overload can guide navigation even when the
    // finished outcome cannot supply either endpoint.
    fn observe(&mut self, rate: f64, kind: OutcomeKind, action: Action, m: Measurement<'_>) {
        let seen = &mut self.observations;
        match kind {
            OutcomeKind::Over | OutcomeKind::Failed => seen.over.push(rate),
            OutcomeKind::Good if action == Action::Held && m.look.below => {
                seen.held.push(rate);
                // An upper check or a retry can also run the full search window.
                if m.duration == Duration::from_secs(60)
                    && seen.full.is_none_or(|(low, _)| rate > low)
                {
                    seen.full = Some((rate, m.look.p99.map(|v| v[0])));
                }
            }
            _ => {}
        }
    }

    fn navigate(&mut self, rate: f64, action: Action) -> Result<f64, &'static str> {
        let over = action.is_over();
        if self.high > 0.0 || over {
            self.search_steps += 1;
            if self.search_steps > MAX_SEARCH_STEPS {
                return Err("The search exceeded the step limit.");
            }
        }
        let floor = self.observations.full.map(|(low, _)| low);
        if floor.is_none() && self.share == Some(1.0) && action != Action::Held {
            if over {
                self.high = rate;
            }
            // Keep the exact midpoint of the former retreat and bisection.
            self.low = Self::midpoint(Self::step(rate, 0.97)?, rate)?;
            return Ok(self.low);
        }
        if floor.is_none() && action == Action::Undecided {
            return Self::step(rate, 1.03);
        }
        if self.role == "confirm" && (!over || floor.is_some()) {
            self.role = "search";
            self.share = None;
            self.upwards = true;
            if floor.is_none() {
                self.high = self.observations.upper(rate).unwrap_or_default();
            }
        }
        match floor {
            Some(low) if rate <= low => {
                // A masked upper can guide a probe but cannot close the bracket.
                self.low = low;
                let tentative = if self.high > low { self.high } else { 0.0 };
                self.high = self.observations.upper(low).unwrap_or(tentative);
            }
            _ if action == Action::Held => self.low = rate,
            Some(low) if self.low >= rate => {
                // The provisional low failed confirmation. Keep the proven floor.
                self.low = low;
                self.high = rate;
            }
            _ => self.high = rate,
        }
        let hint = self.peak_hint.take();
        if self.high == 0.0 {
            if let Some(peak) = hint {
                return Self::step(peak, 1.02);
            }
            return Self::step(self.low, if self.upwards { 1.1 } else { 2.0 });
        }
        if narrow_gap(self.low, self.high).is_none() {
            self.role = "search";
            return Self::midpoint(self.low, self.high);
        }
        let check_high = floor.is_none()
            && self.role == "search"
            && !self.observations.over.contains(&self.high);
        self.role = "confirm";
        if check_high {
            return Ok(self.high);
        }
        self.share = Some(1.0);
        if floor == Some(self.low) {
            // A valid upper this close would already have closed the bracket.
            // Try the midpoint once. If it holds, seek a new upper from there.
            self.high = Self::midpoint(self.low, self.high)?;
            return Ok(self.high);
        }
        Ok(self.low)
    }

    fn start_curve(&mut self, seed: u64, p99: Option<f64>) -> f64 {
        self.limit_found = true;
        self.points.push((1.0, p99));
        self.order = vec![0.1, 0.3, 0.7, 0.8, 0.9, 0.95];
        self.order
            .sort_by_key(|s| xylem_core::seed::derive_seed(seed, &format!("curve/{s}")));
        if self.check_carryover {
            self.order.insert(self.order.iter().position(|&s| s == 0.1).unwrap(), 0.5);
        }
        self.role = "curve";
        self.share = Some(0.5);
        self.low / 2.0
    }

    fn record_curve(&mut self, q: Option<[f64; 3]>, over: bool) {
        let share = self.share.unwrap();
        if self.check_carryover && share == 0.5 {
            self.halves.push(q);
            self.affected = self.half_load_effect();
        }
        if self.role == "curve" {
            let p99 = if over { None } else { q.map(|v| v[0]) };
            self.points.push((share, p99));
        } else if over {
            // A later half-load can also rule out the original interpolation point.
            if let Some((_, p99)) = self.points.iter_mut().find(|p| p.0 == share) {
                *p99 = None;
            }
        }
    }

    fn curve(&mut self, repeat_due: bool) -> Option<f64> {
        if !repeat_due {
            let final_half = self.check_carryover && self.halves.len() < 3;
            let next = self.order.pop().or_else(|| self.middle()).or(final_half.then_some(0.5));
            if let Some(share) = next {
                self.role = if share == 0.5 { "repeat" } else { "curve" };
                self.share = Some(share);
                return Some(self.low * share);
            }
        }
        let (rate, share) = self.pending_repeat.take()?;
        self.role = "overload_repeat";
        self.share = Some(share);
        Some(rate)
    }

    fn middle(&mut self) -> Option<f64> {
        if self.points.len() + usize::from(self.overload_duration.is_some()) >= MAX_CURVE_POINTS {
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
            let [_, [q, lo, hi]] = intervals(&blocks).unwrap();
            let (s, h) = growth(&bins, true);
            println!("{m}  p99 {q} [{lo}, {hi}]  growth {s} ± {h}");
            for (actual, want) in [q, lo, hi, s, h].into_iter().zip(expected[m as usize - 1]) {
                assert!((actual / want - 1.0).abs() < 1e-6, "{actual} vs {want}");
            }
            blocks[0].clear();
            assert_eq!(intervals(&blocks), None);
        }
        // rule_on_runs.interval gets df just below 9 for these centred values.
        let mut r = vec![15, 18, 0, 7, 1, 0, -1, 0, -3, 0, -5, 0, -9, 0, -11, 0, -12];
        r.resize(24, 0);
        let (_, h) = width(r.into_iter().map(f64::from).collect(), None, true);
        assert!((h - 6.60306088442915).abs() < 1e-12);
    }

    #[test]
    fn upper_bound_uses_the_first_crossing_even_if_the_band_rises_again() {
        // The tail falls to 0.9% in every block at key 0. At key 1 only
        // the last five blocks retain that tail, widening the band past 1%.
        let blocks: Vec<_> = (0..10)
            .map(|i| Block::from([(0, 991), (if i < 5 { 1 } else { 100 }, 9)]))
            .collect();
        let [_, [q, _, high]] = intervals(&blocks).unwrap();
        assert!((high - q).abs() < 1e-12 && high < 1.0);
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
            duration: Duration::from_secs(30),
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
        let mut m = measured(&look, &result);
        m.duration = plan.cap(Duration::from_secs(60));
        plan.advance(rate, 7, m).unwrap().map(|(rate, _)| rate)
    }

    fn profile() -> crate::config::ProfileConfig {
        serde_json::from_value(serde_json::json!({
            "experiment": {"name": "scan", "duration": "60s"},
            "stats": {"bucket_duration": "1s"},
            "outcome": {"max_backlog_growth": 0.01},
            "scan": {"search_from": 50, "accuracy": 0.05},
            "traffic_groups": [], "output": {"format": "json", "file": "scan.json"}
        }))
        .unwrap()
    }

    #[test]
    fn peak_hint_only_seeds_the_initial_bracket() {
        let mut scan = profile().scan.unwrap();
        let mut p = Search::new(true);
        assert_eq!(p.start(&scan), 50.0);
        scan.peak_hint = Some(100.0);
        for (over, second, third) in [(true, 45.0, 67.5), (false, 102.0, 204.0)] {
            let mut p = Search::new(true);
            assert_eq!(p.start(&scan), 90.0);
            assert_eq!(probe(&mut p, 90.0, over, 1.0), Some(second));
            assert_eq!(probe(&mut p, second, false, 1.0), Some(third));
        }
    }

    #[test]
    fn flat_curve_completes_without_repeats_by_default() {
        let mut p = Search::new(true);
        let mut next = Some(p.start(&profile().scan.unwrap()));
        while let Some(rate) = next {
            assert_ne!(p.role, "repeat");
            next = probe(&mut p, rate, rate > 100.0, 1.0);
        }
        assert!(p.limit_confirmed());
        assert_eq!(p.affected, None);
        let shares: Vec<_> = p.points.iter().map(|p| p.0).collect();
        assert_eq!(shares, [0.1, 0.3, 0.5, 0.7, 0.8, 0.9, 0.95, 1.0]);
    }

    fn live(plan: &Search, blocks: &[Block], slope: f64, blocked: bool) -> (Look, Vec<f64>) {
        let cfg = profile();
        let end = plan.cap(Duration::from_secs(60)).as_secs() as usize;
        let mut look = Look::default();
        let mut bins = Vec::new();
        for k in 1..=end {
            bins.push((k as f64, k as f64 * slope));
            if look.decide(&bins, &blocks[..k], &cfg, plan, k == end, blocked) {
                let times = look.decisions.iter().map(|d| d["at_secs"].as_f64().unwrap()).collect();
                return (look, times);
            }
        }
        panic!("no decision at the duration cap");
    }

    #[test]
    fn navigation_stops_on_distinct_evidence_and_confirmation_waits() {
        let mut blocks = vec![Block::from([(0, 100)]); 60];
        let mut p = Search::new(true);
        let (look, times) = live(&p, &blocks, 0.0, true);
        assert_eq!(times, [1.0]);
        assert!(!look.over && !look.below && !look.reached);
        assert!(!look.decisions[0]["text"].as_str().unwrap().contains("Growth interval"));
        let (look, times) = live(&p, &blocks, 1.0, false);
        assert!(look.over && !look.reached);
        assert_eq!([look.p50.unwrap(), look.p99.unwrap()], intervals(&blocks[..3]).unwrap());
        assert_eq!(times, [3.0]);
        assert_eq!(live(&p, &blocks, 0.0, false).1, [3.0, 4.0, 5.0]);
        p.retry = true;
        assert_eq!(live(&p, &blocks, 0.0, true).1, [60.0]);

        let mut p = checking_high();
        assert_eq!(live(&p, &blocks, 1.0, false).1, [15.0]);
        assert_eq!(probe(&mut p, 102.0, true, 1.0), Some(100.0));
        assert_eq!(live(&p, &blocks, 1.0, false).1, [15.0]);
        let (look, times) = live(&p, &blocks, 0.0, false);
        assert_eq!(times, [15.0, 30.0, 60.0]);
        assert!(look.reached && look.below);
        blocks[0].clear();
        let (look, times) = live(&p, &blocks, 0.0, false);
        assert_eq!(times, [15.0, 30.0, 60.0]);
        assert!(!look.reached && look.below && look.p99.is_none());
        let result = outcome("undecided", "");
        assert_eq!(p.advance(100.0, 7, measured(&look, &result)), Ok(Some((98.5, "Undecided"))));
    }

    #[test]
    fn confirmations_extend_cap_and_growth_stops_until_the_window_is_long_enough() {
        let slow = 390_000_f64.log(1.01).ceil() as i32;
        let mut blocks = vec![Block::from([(0, 50), (slow, 50)]); 60];
        blocks[0].clear();
        for share in [None, Some(1.0)] {
            let p = Search {
                role: "confirm",
                share,
                ..Search::default()
            };
            for blocked in [true, false] {
                let (look, times) = live(&p, &blocks, 1.0, blocked);
                assert_eq!(times, [15.0, 30.0]);
                assert!(look.decisions[0]["text"]
                    .as_str()
                    .unwrap()
                    .contains("Window may be too short"));
                assert_eq!(look.over, !blocked);
            }
        }
    }

    #[test]
    fn confirmation_uses_the_smallest_bucket_median_and_counts_the_extra_second() {
        let p = checking_high();
        let slow = 1_300_000_f64.log(1.01).ceil() as i32;
        let mut blocks = vec![Block::from([(slow, 100)]); 60];
        assert_eq!(live(&p, &blocks, 1.0, false).1, [15.0, 30.0, 60.0]);
        // Just one fast bucket fits 2% of 16s but not 15s. It is still
        // included because the following bucket is the one that drains.
        blocks[14] = Block::from([(310_000_f64.log(1.01).ceil() as i32, 1)]);
        assert_eq!(live(&p, &blocks, 1.0, false).1, [15.0]);
        blocks.fill(Block::new());
        assert_eq!(live(&p, &blocks, 1.0, true).1, [15.0]);
    }

    #[test]
    fn listed_rates_wait_for_complete_blocks_and_ignore_the_live_cap() {
        let mut cfg = profile();
        cfg.experiment.duration = Some(Duration::from_secs(96));
        let scan = cfg.scan.as_mut().unwrap();
        scan.rates = Some(vec![scan.search_from.take().unwrap()]);
        let p = Search::new(false);
        assert_eq!(p.cap(cfg.experiment.duration.unwrap()), Duration::from_secs(96));
        let bins: Vec<_> = (1..=12).map(|k| (k as f64, 0.0)).collect();
        let blocks = vec![Block::from([(0, 100)]); 6];
        let mut look = Look::default();
        assert!(!look.decide(&bins[..11], &blocks, &cfg, &p, false, true));
        assert!(look.decisions.is_empty());
        assert!(look.decide(&bins, &blocks, &cfg, &p, false, true));
        assert!(look.reached);
    }

    #[test]
    fn curve_and_repeat_check_the_current_one_second_blocks_at_each_look() {
        let mut p = Search { share: Some(0.5), ..Search::default() };
        for role in ["repeat", "curve"] {
            p.role = role;
            for (tail, expected, reached) in [
                (0, &[10.0][..], true),
                (40, &[10.0, 20.0], true),
                (60, &[10.0, 20.0, 30.0], true),
                (90, &[10.0, 20.0, 30.0], false),
            ] {
                let mut blocks = vec![Block::from([(0, 1000)]); 30];
                blocks[5] = Block::from([(0, 1000 - tail), (100, tail)]);
                let (look, times) = live(&p, &blocks, 0.0, false);
                assert_eq!(times, expected, "{role}, {tail}");
                assert_eq!(look.reached, reached, "{role}, {tail}");
                let stop = *expected.last().unwrap() as usize;
                assert_eq!(
                    [look.p50.unwrap(), look.p99.unwrap()],
                    intervals(&blocks[..stop]).unwrap()
                );
            }
        }
        let blocks = vec![Block::from([(0, 100)]); 30];
        let (look, times) = live(&p, &blocks, 1.0, false);
        assert_eq!(times, [10.0]);
        assert!(look.over && !look.reached);
        assert!(!live(&p, &blocks, 0.0, true).0.reached);
        p.retry = true;
        let (look, times) = live(&p, &blocks, 0.0, false);
        assert_eq!(times, [30.0]);
        assert!(!look.reached);
    }

    #[test]
    fn a_wide_median_does_not_delay_a_precise_p99() {
        let p = Search {
            role: "curve",
            share: Some(0.5),
            ..Search::default()
        };
        let blocks: Vec<_> = (0..30)
            .map(|i| {
                let low = if i % 2 == 0 { 40 } else { 60 };
                Block::from([(0, low), (100, 100 - low)])
            })
            .collect();
        let (look, times) = live(&p, &blocks, 0.0, false);
        assert_eq!(times, [10.0]);
        assert!(look.reached);
        let [_, low, high] = look.p50.unwrap();
        assert!(high > 2.0 * low);
    }

    fn confirm_pair(p: &mut Search, low: f64, high: f64) {
        assert_eq!((p.role, p.share, p.low, p.high), ("confirm", Some(1.0), low, high));
        assert!(p.points.is_empty() && p.halves.is_empty() && p.order.is_empty());
        assert_eq!(p.affected, None);
        assert_eq!(probe(p, low, false, 1.0), Some(low / 2.0));
        assert_eq!((p.limit_found, p.role, p.share), (true, "curve", Some(0.5)));
        assert!(probe(p, low / 2.0, false, 1.0).unwrap() < low);
        assert_eq!(p.role, "curve");
    }

    #[test]
    fn confirmation_uses_the_relative_gap_including_the_exact_boundary() {
        let mut p = Search { low: 100.0, ..Search::new(true) };
        assert_eq!(probe(&mut p, 103.0, true, 1.0), Some(100.0));
        confirm_pair(&mut p, 100.0, 103.0);
        assert_eq!(p.confirmed_bracket(), Some((100.0, 103.0, 0.03)));
        assert!(p.limit_confirmed());

        // 1.03 * low rounds to high here, but the reported gap exceeds 3%.
        let mut p = Search { low: 1.0, ..Search::new(true) };
        let mid = probe(&mut p, 1.03, true, 1.0).unwrap();
        assert!(1.0 < mid && mid < 1.03);
        assert_eq!(p.role, "search");
    }

    #[test]
    fn undecided_or_invalid_low_cannot_supply_the_upper() {
        for invalid in [false, true] {
            let mut p = Search { low: 100.0, ..Search::new(true) };
            assert_eq!(probe(&mut p, 102.0, true, 1.0), Some(100.0));
            let look = Look { over: invalid, ..Look::default() };
            let result = outcome(if invalid { "invalid" } else { "undecided" }, "window too short");
            let why = if invalid { "Over" } else { "Undecided" };
            assert_eq!(p.advance(100.0, 7, measured(&look, &result)), Ok(Some((98.5, why))));
            assert_eq!((p.role, p.share), ("confirm", Some(1.0)));
            // 102 is more than 3% above the full hold. Find a closer overload.
            assert_eq!(probe(&mut p, 98.5, false, 9.0), Some(100.25));
            assert_eq!((p.role, p.share, p.limit_found), ("search", None, false));
            assert_eq!(probe(&mut p, 100.25, true, 1.0), Some(49.25));
            assert_eq!(p.confirmed_bracket(), Some((98.5, 100.25, 1.75 / 98.5)));
            assert_eq!(p.points, [(1.0, Some(9.0))]);
        }
    }

    fn checking_high() -> Search {
        let mut p = Search { high: 104.0, ..Search::new(true) };
        assert_eq!(probe(&mut p, 100.0, false, 1.0), Some(102.0));
        let look = Look::default();
        let invalid = outcome("invalid", "backlog not measured");
        let m = Measurement {
            cap_blocked: true,
            shortened: true,
            ..measured(&look, &invalid)
        };
        assert_eq!(p.advance(102.0, 7, m), Ok(Some((102.0, "Over (cap-blocked sends)"))));
        assert_eq!((p.role, p.share), ("confirm", None));
        p
    }

    #[test]
    fn masked_highs_never_reconfirm_a_full_hold() {
        let low = 366847.80165000004;
        let high = 375185.25168750004;
        let look = Look::default();
        let invalid = outcome("invalid", "window too short");
        let capped = |seconds| Measurement {
            cap_blocked: true,
            duration: Duration::from_secs(seconds),
            shortened: seconds < 60,
            ..measured(&look, &invalid)
        };
        let why = "Over (cap-blocked sends)";
        for seconds in [16, 60] {
            // Linux memcached loads 9–11, including a high still invalid at full duration.
            let mut p = Search { low, ..Search::new(true) };
            assert_eq!(p.advance(high, 7, capped(15)), Ok(Some((high, why))));
            assert_eq!((p.role, p.share), ("confirm", None));
            assert_eq!(p.advance(high, 7, capped(seconds)), Ok(Some((low, why))));
            assert_eq!((p.role, p.share), ("confirm", Some(1.0)));
            let mid = low + (high - low) / 2.0;
            assert_eq!(probe(&mut p, low, false, 9.0), Some(mid));
            assert_eq!((p.role, p.share), ("confirm", Some(1.0)));
            let closer = low + (mid - low) / 2.0;
            assert_eq!(p.advance(mid, 7, capped(60)), Ok(Some((closer, why))));
            let undecided = outcome("undecided", "");
            let m = Measurement {
                duration: Duration::from_secs(60),
                ..measured(&look, &undecided)
            };
            let upper = low + (closer - low) / 2.0;
            assert_eq!(p.advance(closer, 7, m), Ok(Some((upper, "Undecided"))));
            assert!(p.observations.over.is_empty() && !p.limit_found);
            assert_eq!(probe(&mut p, upper, true, 1.0), Some(low / 2.0));
            assert_eq!(p.confirmed_bracket(), Some((low, upper, (upper - low) / low)));
            assert_eq!(p.points, [(1.0, Some(9.0))]);
        }
    }

    #[test]
    fn a_full_upper_check_or_search_retry_can_supply_the_hold() {
        let look = Look::default();
        let invalid = outcome("invalid", "backlog not measured");
        for cap_blocked in [true, false] {
            let mut p = Search { low: 100.0, ..Search::new(true) };
            assert_eq!(probe(&mut p, 104.0, true, 1.0), Some(102.0));
            let m = Measurement {
                cap_blocked,
                duration: Duration::from_secs(15),
                shortened: true,
                ..measured(&look, &invalid)
            };
            assert_eq!(p.advance(102.0, 7, m).unwrap().unwrap().0, 102.0);
            assert_eq!((p.share, p.retry), (None, !cap_blocked));
            assert_eq!(probe(&mut p, 102.0, false, 9.0), Some(51.0));
            assert_eq!(p.confirmed_bracket(), Some((102.0, 104.0, 2.0 / 102.0)));
        }
    }

    #[test]
    fn finished_over_or_failed_bounds_search_but_live_over_alone_stops() {
        for over in [true, false] {
            for (name, negative) in
                [("good", false), ("undecided", false), ("over", true), ("failed", true)]
            {
                let result = outcome(name, "");
                let look = Look { over, below: !over, ..Look::default() };
                let m = measured(&look, &result);
                let mut search = Search { low: 100.0, ..Search::new(true) };
                let search_step = search.advance(102.0, 7, m);
                let mut p = checking_high();
                let check = p.advance(102.0, 7, m);
                if negative {
                    assert_eq!(search_step, Ok(Some((100.0, "Over"))));
                    assert_eq!((search.role, search.share), ("confirm", Some(1.0)));
                    assert_eq!(check, Ok(Some((100.0, "Over"))));
                } else if over {
                    let conflict = Err("Live overload disagreed with the finished outcome.");
                    assert_eq!(search_step, conflict);
                    assert_eq!(check, conflict);
                    assert_eq!((search.low, search.high), (100.0, 0.0));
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
                assert!(!p.retry);
            }
        }
        // A hidden worker cap still bounds a high, without confirming a
        // limit against an otherwise non-negative finished outcome.
        for name in ["good", "undecided"] {
            let mut p = Search { low: 100.0, ..Search::new(true) };
            let result = outcome(name, "");
            let below = Look { below: true, ..Look::default() };
            let m = Measurement {
                cap_blocked: true,
                ..measured(&below, &result)
            };
            assert_eq!(p.advance(102.0, 7, m), Ok(Some((102.0, "Over (cap-blocked sends)"))));
            assert_eq!(probe(&mut p, 102.0, true, 1.0), Some(100.0));
            assert_eq!(probe(&mut p, 100.0, false, 1.0), Some(50.0));
            assert!(p.limit_found && !p.limit_confirmed());
        }
    }

    #[test]
    fn a_cap_steers_past_masks_but_only_a_valid_over_bounds_the_bracket() {
        let look = Look { below: true, ..Look::default() };
        let (good, over) = (outcome("good", ""), outcome("over", "cap-blocked sends"));
        let silence = outcome("fault", "silent load connections");
        let held = Measurement {
            duration: Duration::from_secs(60),
            ..measured(&look, &good)
        };
        let capped = Measurement {
            cap_blocked: true,
            ..measured(&look, &over)
        };
        let silent = Measurement { outcome: &silence, ..capped };
        let fault = Err("The load reported a fault.");
        for role in ["curve", "repeat"] {
            let mut p = Search { low: 100.0, ..Search::new(true) };
            p.check_carryover = true;
            let mut rate = 102.0;
            // Each load runs at the rate that the previous one asked for.
            for (m, next) in [
                (silent, 102.0), // Recheck the upper.
                (silent, 100.0), // Confirm the low.
                (held, 101.0),   // The silent 102 cannot close the bracket.
                (silent, 100.5), // Nor can 101.
                (capped, 50.0),  // A valid over does, and the curve starts.
            ] {
                assert!(!p.limit_found);
                rate = p.advance(rate, 7, m).unwrap().unwrap().0;
                assert_eq!(rate, next);
            }
            assert_eq!(p.confirmed_bracket(), Some((100.0, 100.5, 0.5 / 100.0)));
            while p.role != role {
                rate = probe(&mut p, rate, false, 1.0).unwrap();
            }
            assert_eq!(p.advance(rate, 7, silent), fault, "{role}");
        }
        let steered = Ok(Some((102.0, "Over (cap-blocked sends)")));
        for (name, reason, cap_blocked, next) in [
            ("fault", "silent load connections", false, fault),
            ("fault", "wrong answers", true, fault),
            ("fault", "error replies", true, fault),
            ("fault", "lost connections", true, fault),
            ("invalid", "client idle time", true, steered),
            ("invalid", "client idle time not measured", true, steered),
            ("invalid", "CPU wait", true, steered),
        ] {
            let outcome = &outcome(name, reason);
            let m = Measurement { outcome, cap_blocked, ..held };
            let mut p = Search { low: 100.0, ..Search::new(true) };
            assert_eq!(p.advance(102.0, 7, m), next, "{reason}");
            assert!(p.observations.over.is_empty());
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
            ("curve", Some(0.5), true),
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
            let full = if role == "search" { 60 } else { 30 };
            assert_eq!(p.cap(Duration::from_secs(60)), Duration::from_secs(full));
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
            assert!(p.limit_found && !p.limit_confirmed());
            assert!(p.points.is_empty());
        }
    }

    #[test]
    fn confirmation_recovers_on_retry_and_only_valid_halves_count() {
        let mut p = checking_high();
        p.check_carryover = true;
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
        assert!(p.retry && !p.limit_confirmed());
        assert_eq!(probe(&mut p, 102.0, true, 1.0), Some(100.0));
        assert_eq!(probe(&mut p, 100.0, false, 1.0), Some(50.0));
        assert_eq!(p.advance(50.0, 7, m), Ok(Some((50.0, "Invalid. Retry at full duration"))));
        let mut next = probe(&mut p, 50.0, false, 1.0);
        assert!(p.limit_confirmed());
        while let Some(rate) = next {
            next = probe(&mut p, rate, false, 1.0);
        }
        assert_eq!(p.affected, Some(false));
        assert_eq!(p.points.len(), 8);
    }

    #[test]
    fn half_loads_require_separation_or_equivalence_across_distinct_bands() {
        let base = Some([100.0; 3]);
        let edge = Some([105.0; 3]);
        let beyond = Some([105.01; 3]);
        let middle = Some([104.0; 3]);
        let good = outcome("good", "");
        for (bands, second, last) in [
            // The estimates drift by 7.58%, but all three intervals overlap.
            ([Some([100.0, 96.0, 105.0]), middle, Some([107.58, 103.0, 112.0])], None, None),
            ([base, edge, base], None, Some(false)),
            ([base, Some([106.0, 105.0, 107.0]), base], None, None),
            // Only the wide interval's own endpoints differ by more than 5%.
            ([middle, Some([104.0, 100.0, 108.0]), middle], None, Some(false)),
            ([beyond, base, None], Some(true), Some(true)),
            ([base, None, beyond], None, Some(true)),
            ([base, None, edge], None, None),
        ] {
            let mut p = Search {
                role: "curve",
                share: Some(0.5),
                check_carryover: true,
                low: 100.0,
                high: 102.0,
                limit_found: true,
                ..Search::default()
            };
            let decisions = bands.map(|p99| {
                let look = Look { p99, ..Look::default() };
                p.advance(50.0, 7, measured(&look, &good)).unwrap();
                p.affected
            });
            assert_eq!(decisions, [None, second, last], "{bands:?}");
            assert!(p.limit_confirmed());
        }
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
            check_carryover: true,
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
    fn sublimit_failures_revoke_confirmation_on_curve_and_repeats() {
        let below = Look { below: true, ..Look::default() };
        for name in ["over", "failed"] {
            let result = outcome(name, "");
            let m = measured(&below, &result);
            for (role, share) in [("curve", 0.5), ("curve", 0.95), ("repeat", 0.5)] {
                let mut p = Search {
                    role,
                    share: Some(share),
                    check_carryover: true,
                    low: 100.0,
                    high: 102.0,
                    limit_found: true,
                    ..Search::default()
                };
                assert!(p.limit_confirmed());
                assert_eq!(p.advance(100.0 * share, 7, m), Ok(Some((50.0, "Over"))));
                assert!(p.limit_found && !p.limit_confirmed());
            }
        }
    }

    #[test]
    fn first_curve_overload_repeats_once_at_the_finished_window() {
        let blocks = vec![Block::from([(0, 100)]); 30];
        for (name, seconds) in [("over", 11), ("failed", 21), ("over", 30)] {
            let mut p = Search::new(true);
            let mut rate = p.start(&profile().scan.unwrap());
            while !p.limit_found {
                rate = probe(&mut p, rate, rate > 100.0, 10.0).unwrap();
            }
            let (look, _) = live(&p, &blocks, 1.0, false);
            let result = outcome(name, "");
            let duration = Duration::from_secs(seconds);
            let m = Measurement {
                duration,
                shortened: seconds < 30,
                ..measured(&look, &result)
            };
            let (between, _) = p.advance(rate, 7, m).unwrap().unwrap();
            assert_ne!(between, rate);
            assert_eq!(probe(&mut p, between, false, 1.0), Some(rate));
            assert_eq!((p.role, p.share), ("overload_repeat", Some(0.5)));
            assert_eq!(p.full_duration(Duration::from_secs(60)), duration);
            assert_eq!(live(&p, &blocks, 0.0, false).1, [seconds as f64]);
            let mut next = probe(&mut p, rate, false, 100.0);
            assert!(!p.limit_confirmed());
            while let Some(r) = next {
                assert_eq!(p.role, "curve");
                next = probe(&mut p, r, r == 30.0 || r == 70.0, 1.0);
            }
            assert!(p.points.contains(&(0.5, None)));
            assert_eq!(p.points.len(), 13);
        }
    }

    #[test]
    fn overload_repeat_is_separate_from_all_three_carryover_loads() {
        for first in 0..3 {
            let mut p = Search { low: 100.0, ..Search::new(true) };
            p.check_carryover = true;
            let mut next = Some(p.start_curve(7, Some(1.0)));
            let mut order = vec![];
            while let Some(rate) = next {
                order.push((rate, p.role));
                let diagnostic = p.role == "overload_repeat";
                let over = rate == 50.0 && !diagnostic && p.halves.len() == first;
                next = probe(&mut p, rate, over, if diagnostic { 100.0 } else { 1.0 });
            }
            assert_eq!(order.len(), 10);
            assert!(order.contains(&(50.0, "overload_repeat")));
            assert!(order.windows(2).any(|w| w == [(10.0, "curve"), (50.0, "repeat")]));
            assert_eq!((p.halves.len(), p.affected), (3, Some(false)));
            assert!(p.points.contains(&(0.5, None)));
        }
    }

    #[test]
    fn undecided_high_retries_above_the_same_low() {
        for capped in [false, true] {
            let mut p = checking_high();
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
            assert_eq!(probe(&mut p, mid, true, 1.0), Some(100.0));
            confirm_pair(&mut p, 100.0, mid);
            assert_eq!((p.limit_found, p.low, p.revoked), (true, 100.0, capped));
            assert_eq!(p.limit_confirmed(), !capped);
            assert_eq!((p.points.len(), p.halves.len()), (2, 0));
        }
    }

    #[test]
    fn invalid_low_stops_even_with_a_valid_over() {
        for reason in ["CPU wait", "unblocked late sends", "backlog not measured"] {
            let mut p = Search { low: 100.0, ..Search::new(true) };
            assert_eq!(probe(&mut p, 102.0, true, 1.0), Some(100.0));
            let below = Look { below: true, ..Look::default() };
            let invalid = outcome("invalid", reason);
            assert_eq!(
                p.advance(100.0, 7, measured(&below, &invalid)),
                Err("The confirmation was invalid.")
            );
            assert!(!p.limit_found && p.points.is_empty());
        }
    }

    #[test]
    fn failed_full_hold_keeps_the_exact_midpoint_and_mixed_upper() {
        let high = 1227358.80485625;
        let low = 1208948.4227834065;
        let mut p = Search::new(true);
        let mut rate = high;
        while p.role == "search" {
            rate = probe(&mut p, rate, rate > high, 1.0).unwrap();
        }
        assert_eq!(rate, high);
        let failed = outcome("failed", "write-blocked sends");
        assert_eq!(
            p.advance(rate, 7, measured(&Look::default(), &failed)),
            Ok(Some((low, "Over")))
        );
        confirm_pair(&mut p, low, high);
        assert_eq!(p.confirmed_bracket(), Some((low, high, (high - low) / low)));
        assert_eq!(p.mixed_rates(), [high]);
    }

    #[test]
    fn valid_over_skips_the_upper_check_and_descent_uses_only_full_holds() {
        let mut p = Search::new(true);
        let mut rate = 308566.626;
        while p.role == "search" {
            rate = probe(&mut p, rate, rate >= 462849.939, 1.0).unwrap();
        }
        for high in [453207.2319375, 446409.1234584375, 439712.98660656094, 433117.2918074625] {
            assert_eq!((rate, p.role, p.share), (high, "confirm", Some(1.0)));
            assert_eq!(p.cap(Duration::from_secs(60)), Duration::from_secs(60));
            rate = probe(&mut p, rate, true, 1.0).unwrap();
        }
        assert_eq!(rate, 426620.53243035055);
        confirm_pair(&mut p, rate, 433117.2918074625);
        assert!(p.limit_confirmed() && p.mixed_rates().is_empty());
    }

    #[test]
    fn last_scheduled_confirmation_can_close_the_bracket_at_the_step_limit() {
        for held in [true, false] {
            let mut p = Search::new(true);
            // Halve down to 100, then bisect six times to propose the low on step 30.
            let mut rate = 100.0 * 2.0_f64.powi(23);
            for step in 1..=30 {
                rate = probe(&mut p, rate, step <= 24, 1.0).unwrap();
            }
            assert_eq!((rate, p.role, p.share), (98.4375, "confirm", Some(1.0)));
            let look = Look { below: true, ..Look::default() };
            let result = outcome(if held { "good" } else { "undecided" }, "");
            let m = Measurement {
                duration: Duration::from_secs(60),
                ..measured(&look, &result)
            };
            let next = p.advance(rate, 7, m);
            if held {
                assert_eq!(next, Ok(Some((rate / 2.0, "Held"))));
                assert!(p.limit_confirmed());
            } else {
                assert_eq!(next, Err("The search exceeded the step limit."));
                assert!(!p.limit_found);
            }
        }
    }

    #[test]
    fn non_converging_search_stops_at_step_limit() {
        let mut p = Search { low: 100.0, ..Search::new(true) };
        let undecided = outcome("undecided", "");
        let mut rate = probe(&mut p, 102.0, true, 1.0).unwrap();
        let mut stopped = None;
        for _ in 0..=MAX_SEARCH_STEPS {
            match p.advance(rate, 7, measured(&Look::default(), &undecided)) {
                Ok(Some((next, _))) => {
                    assert!(next < rate);
                    rate = next;
                }
                Err(reason) => {
                    stopped = Some(reason);
                    break;
                }
                Ok(None) => panic!("unexpected curve completion"),
            }
        }
        assert_eq!(stopped, Some("The search exceeded the step limit."));
        assert!(!p.limit_found && p.confirmed_bracket().is_none());
        assert_eq!(Search::step(f64::MAX, 2.0), Err("The search cannot advance the rate further."));
    }

    #[test]
    fn a_masked_cap_then_a_good_recheck_still_needs_a_valid_over() {
        let mut p = checking_high();
        let mut rate = probe(&mut p, 102.0, false, 1.0).unwrap();
        assert_eq!((rate, p.role, p.low), (102.0 * 1.1, "search", 102.0));
        while !p.limit_found {
            rate = probe(&mut p, rate, rate > 110.0, 1.0).unwrap();
        }
        assert!(p.limit_confirmed() && p.low > 102.0 && p.high > 110.0);
        assert!(p.mixed_rates().is_empty());
    }

    #[test]
    fn confirmation_retreat_repeats_and_steepest_midpoints() {
        for (name, overload_last) in [("over", true), ("invalid", false)] {
            let mut p = checking_high();
            p.check_carryover = true;
            let result = outcome(name, "window too short");
            let look = Look::default();
            let m = Measurement {
                cap_blocked: true,
                ..measured(&look, &result)
            };
            assert_eq!(p.advance(102.0, 7, m), Ok(Some((100.0, "Over (cap-blocked sends)"))));
            assert_eq!(p.observations.upper(100.0), (name == "over").then_some(102.0));
            assert_eq!((p.role, p.share), ("confirm", Some(1.0)));
            assert_eq!(probe(&mut p, 100.0, true, 1.0), Some(98.5));
            assert_eq!(probe(&mut p, 98.5, false, 10.0), Some(49.25));
            let mut job = probe(&mut p, 49.25, false, 1.0);
            assert_eq!(p.confirmed_bracket(), Some((98.5, 100.0, 1.5 / 98.5)));
            assert_eq!(p.mixed_rates(), [100.0]);
            let mut order = vec![];
            while let Some(x) = job {
                assert_eq!(p.cap(Duration::from_secs(60)), Duration::from_secs(30));
                let share = p.share.unwrap();
                order.push(share);
                // The sixth midpoint consumes the last slot, even if it overloads.
                let over = overload_last && order.len() == 13;
                job = probe(&mut p, x, over, if share == 0.5 { 2.0 } else { 1.0 });
            }
            assert_eq!(order.len(), 14);
            assert_eq!((p.limit_found, p.limit_confirmed()), (true, !overload_last));
            assert_eq!(p.affected, Some(true));
            assert_eq!(p.points.len(), 14);
            assert!(order.windows(2).any(|s| s == [0.1, 0.5]));
            assert_eq!(order[7], 0.975);
            assert!(order[7..13].windows(2).all(|s| s[1] == (s[0] + 1.0) / 2.0));
            assert_eq!(order.last(), Some(&0.5));
        }
    }
}
