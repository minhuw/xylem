//! Command selection strategies for protocols
//!
//! Provides abstractions for selecting which command to execute
//! on each request, supporting weighted random selection, and
//! [`OperationsConfig::selector`], which builds a selector from an operations
//! config the way every key-value protocol (Redis, Memcached, Masstree)
//! takes it.
//!
//! [`OperationsConfig::selector`]: crate::configs::OperationsConfig::selector

use crate::configs::KeysConfig;
use rand::rngs::SmallRng;
use rand::SeedableRng;
use rand_distr::{weighted::WeightedIndex, Distribution as RandDistribution};

/// Trait for command selection strategies
pub trait CommandSelector<T>: Send
where
    T: Clone,
{
    /// Select the next command to execute
    fn next_command(&mut self) -> T;

    /// Check if this selector has per-command key generators
    fn has_per_command_keys(&self) -> bool {
        false
    }

    /// Generate key for the current command (if per-command keys are enabled)
    /// Returns None if per-command keys are not supported
    fn generate_key_for_command(&mut self, _command: &T) -> Option<u64> {
        None
    }

    /// Reset the selector state
    fn reset(&mut self) {
        // Default: no-op for stateless selectors
    }
}

/// Fixed command selector - always returns the same command
pub struct FixedCommandSelector<T> {
    command: T,
}

impl<T: Clone> FixedCommandSelector<T> {
    pub fn new(command: T) -> Self {
        Self { command }
    }
}

impl<T: Clone + Send> CommandSelector<T> for FixedCommandSelector<T> {
    fn next_command(&mut self) -> T {
        self.command.clone()
    }
}

/// Key generator trait, re-exported from `crate::workload::KeyGeneratorTrait`
/// We use a trait object to avoid tight coupling to KeyGeneration enum
pub use crate::workload::KeyGeneratorTrait as KeyGenerator;

/// Weighted command selector - selects commands with specified probabilities
pub struct WeightedCommandSelector<T> {
    commands: Vec<T>,
    weights: WeightedIndex<f64>,
    rng: SmallRng,
    /// Optional per-command key generators
    /// If present, maps command index to its key generator
    per_command_keys: Option<Vec<Box<dyn KeyGenerator>>>,
    /// Track the last selected command index for key generation
    last_command_idx: Option<usize>,
}

impl<T: Clone> WeightedCommandSelector<T> {
    /// Create a new weighted command selector with explicit seed
    ///
    /// # Parameters
    /// - `commands_weights`: Vector of (command, weight) pairs
    /// - `seed`: Optional seed for reproducibility (None = use entropy)
    ///
    /// # Returns
    /// Error if weights are invalid (empty, negative, or all zero)
    pub fn with_seed(commands_weights: Vec<(T, f64)>, seed: Option<u64>) -> anyhow::Result<Self> {
        if commands_weights.is_empty() {
            anyhow::bail!("WeightedCommandSelector requires at least one command");
        }

        let (commands, weights): (Vec<_>, Vec<_>) = commands_weights.into_iter().unzip();

        // Validate weights
        for (i, &weight) in weights.iter().enumerate() {
            if weight < 0.0 {
                anyhow::bail!("Weight {} is negative: {}", i, weight);
            }
        }

        let total_weight: f64 = weights.iter().sum();
        if total_weight == 0.0 {
            anyhow::bail!("All weights are zero");
        }

        let weights_idx = WeightedIndex::new(weights)?;
        let rng = match seed {
            Some(s) => SmallRng::seed_from_u64(s),
            None => SmallRng::from_os_rng(),
        };

        Ok(Self {
            commands,
            weights: weights_idx,
            rng,
            per_command_keys: None,
            last_command_idx: None,
        })
    }

    /// Create a weighted selector with per-command key generators
    ///
    /// # Parameters
    /// - `commands_weights`: Vector of (command, weight) pairs
    /// - `key_generators`: Per-command key generators (must match length of commands)
    /// - `seed`: Optional seed for reproducibility (None = use entropy)
    ///
    /// # Returns
    /// Error if weights are invalid or key_generators length doesn't match commands
    pub fn with_per_command_keys(
        commands_weights: Vec<(T, f64)>,
        key_generators: Vec<Box<dyn KeyGenerator>>,
        seed: Option<u64>,
    ) -> anyhow::Result<Self> {
        if commands_weights.len() != key_generators.len() {
            anyhow::bail!(
                "Number of key generators ({}) must match number of commands ({})",
                key_generators.len(),
                commands_weights.len()
            );
        }

        let mut selector = Self::with_seed(commands_weights, seed)?;
        selector.per_command_keys = Some(key_generators);
        Ok(selector)
    }
}

impl<T: Clone + Send> CommandSelector<T> for WeightedCommandSelector<T> {
    fn next_command(&mut self) -> T {
        let idx = self.weights.sample(&mut self.rng);
        self.last_command_idx = Some(idx);
        self.commands[idx].clone()
    }

    fn has_per_command_keys(&self) -> bool {
        self.per_command_keys.is_some()
    }

    fn generate_key_for_command(&mut self, _command: &T) -> Option<u64> {
        if let (Some(key_gens), Some(idx)) = (&mut self.per_command_keys, self.last_command_idx) {
            Some(key_gens[idx].next_key())
        } else {
            None
        }
    }

    fn reset(&mut self) {
        self.last_command_idx = None;
        if let Some(key_gens) = &mut self.per_command_keys {
            for gen in key_gens.iter_mut() {
                gen.reset();
            }
        }
    }
}

/// A weighted selector over `commands`, each an operation, its weight and
/// optionally its own key distribution
///
/// With any per-command key distribution, every command draws keys from its
/// own generator (`keys` for those without one); otherwise the protocol
/// draws them. A per-command distribution must keep the prefix and value
/// size of `keys`: value sizes vary per command through
/// `value_size.per_command`.
pub fn weighted_selector<T: Clone + Send + 'static>(
    commands: Vec<(T, f64, Option<&KeysConfig>)>,
    keys: &KeysConfig,
    seed: Option<u64>,
) -> anyhow::Result<Box<dyn CommandSelector<T>>> {
    let per_command = commands.iter().any(|(_, _, keys)| keys.is_some());
    let mut weighted = Vec::with_capacity(commands.len());
    let mut generators = Vec::new();
    for (command, weight, command_keys) in commands {
        weighted.push((command, weight));
        let config = command_keys.unwrap_or(keys);
        config.validate()?;
        anyhow::ensure!(
            config.prefix() == keys.prefix(),
            "Per-command key prefixes are unsupported"
        );
        anyhow::ensure!(
            config.value_size() == keys.value_size(),
            "Use value_size.per_command for per-command value sizes"
        );
        if per_command {
            generators.push(Box::new(config.to_key_gen(seed)?) as Box<dyn KeyGenerator>);
        }
    }
    if per_command {
        Ok(Box::new(WeightedCommandSelector::with_per_command_keys(
            weighted, generators, seed,
        )?))
    } else {
        Ok(Box::new(WeightedCommandSelector::with_seed(weighted, seed)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, Clone, PartialEq)]
    enum TestCommand {
        Get,
        Set,
        Delete,
    }

    #[test]
    fn test_fixed_selector() {
        let mut selector = FixedCommandSelector::new(TestCommand::Get);

        for _ in 0..100 {
            assert_eq!(selector.next_command(), TestCommand::Get);
        }
    }

    #[test]
    fn test_weighted_selector_basic() {
        let commands =
            vec![(TestCommand::Get, 0.7), (TestCommand::Set, 0.2), (TestCommand::Delete, 0.1)];

        let mut selector =
            WeightedCommandSelector::with_seed(commands, None).expect("Failed to create selector");

        // Sample many times and verify all commands appear
        let mut seen_get = false;
        let mut seen_set = false;
        let mut seen_delete = false;

        for _ in 0..1000 {
            match selector.next_command() {
                TestCommand::Get => seen_get = true,
                TestCommand::Set => seen_set = true,
                TestCommand::Delete => seen_delete = true,
            }
        }

        assert!(seen_get, "Should have seen Get command");
        assert!(seen_set, "Should have seen Set command");
        assert!(seen_delete, "Should have seen Delete command");
    }

    #[test]
    fn test_weighted_selector_distribution() {
        let commands = vec![(TestCommand::Get, 0.8), (TestCommand::Set, 0.2)];

        let mut selector = WeightedCommandSelector::with_seed(commands, Some(42))
            .expect("Failed to create selector");

        let mut get_count = 0;
        let mut set_count = 0;
        let samples = 10000;

        for _ in 0..samples {
            match selector.next_command() {
                TestCommand::Get => get_count += 1,
                TestCommand::Set => set_count += 1,
                _ => {}
            }
        }

        let get_ratio = get_count as f64 / samples as f64;
        let set_ratio = set_count as f64 / samples as f64;

        // Should be close to 0.8 and 0.2 (allow 5% tolerance)
        assert!((get_ratio - 0.8).abs() < 0.05, "Get ratio {} not close to 0.8", get_ratio);
        assert!((set_ratio - 0.2).abs() < 0.05, "Set ratio {} not close to 0.2", set_ratio);
    }

    #[test]
    fn test_weighted_selector_reproducible() {
        let commands =
            vec![(TestCommand::Get, 0.5), (TestCommand::Set, 0.3), (TestCommand::Delete, 0.2)];

        let mut selector1 = WeightedCommandSelector::with_seed(commands.clone(), Some(123))
            .expect("Failed to create selector");
        let mut selector2 = WeightedCommandSelector::with_seed(commands, Some(123))
            .expect("Failed to create selector");

        for _ in 0..100 {
            assert_eq!(selector1.next_command(), selector2.next_command());
        }
    }

    #[test]
    fn test_weighted_selector_empty_commands() {
        let commands: Vec<(TestCommand, f64)> = vec![];
        let result = WeightedCommandSelector::with_seed(commands, None);
        assert!(result.is_err());
    }

    #[test]
    fn test_weighted_selector_negative_weight() {
        let commands = vec![(TestCommand::Get, 0.8), (TestCommand::Set, -0.2)];
        let result = WeightedCommandSelector::with_seed(commands, None);
        assert!(result.is_err());
    }

    #[test]
    fn test_weighted_selector_all_zero_weights() {
        let commands = vec![(TestCommand::Get, 0.0), (TestCommand::Set, 0.0)];
        let result = WeightedCommandSelector::with_seed(commands, None);
        assert!(result.is_err());
    }

    #[test]
    fn test_weighted_selector_single_command() {
        let commands = vec![(TestCommand::Get, 1.0)];
        let mut selector =
            WeightedCommandSelector::with_seed(commands, None).expect("Failed to create selector");

        for _ in 0..100 {
            assert_eq!(selector.next_command(), TestCommand::Get);
        }
    }
}
