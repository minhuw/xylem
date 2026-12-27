//! Statistical distributions for workload generation
//!
//! Provides reusable distribution implementations used by:
//! - Key generation (Zipfian for hot-key workloads)
//! - Inter-arrival timing (Exponential for Poisson process)
//! - Value size variation (Normal)

use rand::rngs::SmallRng;
use rand::SeedableRng;
use rand_distr::{Distribution as RandDistribution, Exp, Normal, Uniform, Zipf};

/// Trait for all distributions
pub trait Distribution: Send {
    /// Sample a value from this distribution
    fn sample(&mut self) -> f64;

    /// Reset the distribution state
    fn reset(&mut self) {
        // Default: no-op (most distributions are stateless except RNG)
    }
}

/// Zipfian distribution (power law, hot-key pattern)
///
/// Used for:
/// - Key selection (hot keys accessed more frequently)
/// - Connection selection (some connections handle more traffic)
///
/// The Zipfian distribution follows a power law where the frequency of an item
/// is inversely proportional to its rank. With exponent s (theta):
/// - s = 0.0: Uniform distribution
/// - s = 0.99: Typical database workload (YCSB default)
/// - s = 1.0: Classic Zipf (frequency ∝ 1/rank)
/// - s > 1.0: More skewed toward low-rank items
#[derive(Debug)]
pub struct ZipfianDistribution {
    /// Number of items (range: 0..n-1)
    n: u64,
    /// Exponent (theta): higher = more skewed
    s: f64,
    /// Random number generator
    rng: SmallRng,
    /// Underlying Zipf distribution
    dist: Zipf<f64>,
}

impl ZipfianDistribution {
    /// Create a new Zipfian distribution with entropy-based seed
    pub fn new(n: u64, s: f64) -> anyhow::Result<Self> {
        Self::with_seed(n, s, None)
    }

    /// Create a new Zipfian distribution with explicit seed
    pub fn with_seed(n: u64, s: f64, seed: Option<u64>) -> anyhow::Result<Self> {
        if n == 0 {
            anyhow::bail!("Zipfian n must be > 0");
        }
        if s < 0.0 {
            anyhow::bail!("Zipfian s (exponent) must be >= 0.0");
        }

        let rng = match seed {
            Some(s) => SmallRng::seed_from_u64(s),
            None => SmallRng::from_os_rng(),
        };
        let dist = Zipf::new(n as f64, s)?;

        Ok(Self { n, s, rng, dist })
    }

    /// Sample and return 0-indexed value (0..n-1)
    pub fn sample_key(&mut self) -> u64 {
        // rand_distr also draws values above n if theta is within about 1e-15 of 1
        loop {
            let sample = self.dist.sample(&mut self.rng);
            let key = (sample as u64).saturating_sub(1);
            if key < self.n {
                return key;
            }
        }
    }

    /// Get the number of items
    pub fn n(&self) -> u64 {
        self.n
    }

    /// Get the exponent (theta)
    pub fn exponent(&self) -> f64 {
        self.s
    }
}

impl Distribution for ZipfianDistribution {
    fn sample(&mut self) -> f64 {
        self.dist.sample(&mut self.rng)
    }

    fn reset(&mut self) {}
}

impl Clone for ZipfianDistribution {
    fn clone(&self) -> Self {
        // Clone RNG state and recreate distribution with same parameters
        Self {
            n: self.n,
            s: self.s,
            rng: self.rng.clone(),
            dist: Zipf::new(self.n as f64, self.s).expect("Zipf params validated in constructor"),
        }
    }
}

/// Exponential distribution (Poisson inter-arrival times)
pub struct ExponentialDistribution {
    lambda: f64,
    rng: SmallRng,
    dist: Exp<f64>,
}

impl ExponentialDistribution {
    pub fn new(lambda: f64) -> anyhow::Result<Self> {
        Self::with_seed(lambda, None)
    }

    pub fn with_seed(lambda: f64, seed: Option<u64>) -> anyhow::Result<Self> {
        if lambda <= 0.0 {
            anyhow::bail!("Exponential lambda must be > 0");
        }

        let rng = match seed {
            Some(s) => SmallRng::seed_from_u64(s),
            None => SmallRng::from_os_rng(),
        };
        let dist = Exp::new(lambda)?;

        Ok(Self { lambda, rng, dist })
    }

    pub fn sample_inter_arrival(&mut self) -> f64 {
        self.dist.sample(&mut self.rng)
    }

    pub fn lambda(&self) -> f64 {
        self.lambda
    }
}

impl Distribution for ExponentialDistribution {
    fn sample(&mut self) -> f64 {
        self.dist.sample(&mut self.rng)
    }

    fn reset(&mut self) {}
}

/// Uniform distribution
pub struct UniformDistribution {
    min: f64,
    max: f64,
    rng: SmallRng,
    dist: Uniform<f64>,
}

impl UniformDistribution {
    pub fn new(min: f64, max: f64) -> anyhow::Result<Self> {
        Self::with_seed(min, max, None)
    }

    pub fn with_seed(min: f64, max: f64, seed: Option<u64>) -> anyhow::Result<Self> {
        if min >= max {
            anyhow::bail!("Uniform min must be < max");
        }

        let rng = match seed {
            Some(s) => SmallRng::seed_from_u64(s),
            None => SmallRng::from_os_rng(),
        };
        let dist = Uniform::new(min, max)?;

        Ok(Self { min, max, rng, dist })
    }

    pub fn min(&self) -> f64 {
        self.min
    }

    pub fn max(&self) -> f64 {
        self.max
    }
}

impl Distribution for UniformDistribution {
    fn sample(&mut self) -> f64 {
        self.dist.sample(&mut self.rng)
    }
}

/// Normal (Gaussian) distribution
#[derive(Debug)]
pub struct NormalDistribution {
    mean: f64,
    std_dev: f64,
    rng: SmallRng,
    dist: Normal<f64>,
}

impl NormalDistribution {
    pub fn new(mean: f64, std_dev: f64) -> anyhow::Result<Self> {
        Self::with_seed(mean, std_dev, None)
    }

    pub fn with_seed(mean: f64, std_dev: f64, seed: Option<u64>) -> anyhow::Result<Self> {
        if std_dev <= 0.0 {
            anyhow::bail!("Normal std_dev must be > 0");
        }

        let rng = match seed {
            Some(s) => SmallRng::seed_from_u64(s),
            None => SmallRng::from_os_rng(),
        };
        let dist = Normal::new(mean, std_dev)?;

        Ok(Self { mean, std_dev, rng, dist })
    }

    pub fn mean(&self) -> f64 {
        self.mean
    }

    pub fn std_dev(&self) -> f64 {
        self.std_dev
    }
}

impl Distribution for NormalDistribution {
    fn sample(&mut self) -> f64 {
        self.dist.sample(&mut self.rng)
    }
}

impl Clone for NormalDistribution {
    fn clone(&self) -> Self {
        // Clone RNG state and recreate distribution with same parameters
        Self {
            mean: self.mean,
            std_dev: self.std_dev,
            rng: self.rng.clone(),
            dist: Normal::new(self.mean, self.std_dev)
                .expect("Normal params validated in constructor"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_zipfian_basic() {
        let mut dist = ZipfianDistribution::new(100, 0.99).expect("Failed to create Zipfian");
        for _ in 0..1000 {
            let key = dist.sample_key();
            assert!(key < 100, "Key {} out of range [0, 100)", key);
        }
    }

    #[test]
    fn test_zipfian_theta_near_one_stays_in_range() {
        for theta in [1.0 - 1e-15, 1.0 - f64::EPSILON / 2.0, 1.0 + f64::EPSILON, 1.0 + 1e-15] {
            let mut dist = ZipfianDistribution::with_seed(10, theta, Some(1))
                .expect("Failed to create Zipfian");
            for _ in 0..1000 {
                let key = dist.sample_key();
                assert!(key < 10, "theta={theta:e}: key {key} out of range 0..10");
            }
        }
    }

    #[test]
    fn test_exponential_basic() {
        let mut dist = ExponentialDistribution::new(1000.0).expect("Failed to create Exponential");
        for _ in 0..100 {
            let sample = dist.sample_inter_arrival();
            assert!(sample >= 0.0, "Sample should be non-negative");
        }
    }

    #[test]
    fn test_uniform_basic() {
        let mut dist = UniformDistribution::new(10.0, 20.0).expect("Failed to create Uniform");
        for _ in 0..1000 {
            let sample = dist.sample();
            assert!((10.0..20.0).contains(&sample), "Sample {} out of range", sample);
        }
    }

    #[test]
    fn test_normal_basic() {
        let mut dist =
            NormalDistribution::with_seed(100.0, 10.0, Some(1)).expect("Failed to create Normal");
        let samples: Vec<f64> = (0..10_000).map(|_| dist.sample()).collect();
        let count = samples.len() as f64;
        let mean = samples.iter().sum::<f64>() / count;
        let std_dev = (samples.iter().map(|s| (s - mean).powi(2)).sum::<f64>() / count).sqrt();
        // Ten standard errors or more, so another generator's numbers pass too
        assert!((mean - 100.0).abs() < 1.0, "mean {mean}");
        assert!((std_dev - 10.0).abs() < 1.0, "standard deviation {std_dev}");
    }
}
