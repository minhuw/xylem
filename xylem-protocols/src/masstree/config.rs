//! Config-aware Masstree construction.
use crate::configs::key_width;
use crate::configs::{MasstreeCommandParams, MasstreeConfig, OperationsConfig, ValueSizeConfig};
use crate::masstree::{MasstreeDraws, MasstreeOp, MasstreeProtocol};
use crate::workload::CommandSelector;
use anyhow::{bail, Result};

impl MasstreeProtocol {
    /// Construct a workload with the configured operations, keys, prefix,
    /// value sizes, random data and insertion phase.
    pub fn from_config(config: &MasstreeConfig, seed: Option<u64>) -> Result<Self> {
        let verify = config.validate_verify()?;
        let mut protocol = Self::with_draws(
            config.draws(seed)?,
            config.keys.value_size(),
            config.keys.prefix().to_string(),
            None, // insert_phase handled below
        );
        protocol.key_prefix.1 =
            key_width(config.key_size, &config.keys, &config.operations, &config.insert_phase)?;

        // Apply insert phase if configured
        if let Some(insert) = &config.insert_phase {
            let (count, size) = insert.resolve(&config.keys)?;
            protocol = protocol.with_insert_phase(count, size);
        }

        if let Some((verify_seed, expected_size)) = verify {
            protocol = protocol.with_verify(verify_seed, expected_size);
        }

        Ok(protocol)
    }

    /// Before each load's warmup, prepare fresh request draws using the original
    /// configuration and the load's measurement seed. Pending GETs keep their keys.
    pub fn prepare_measurement(&mut self, config: &MasstreeConfig, seed: u64) -> Result<()> {
        self.draws.prepare(config.draws(Some(seed))?);
        Ok(())
    }
}

impl MasstreeConfig {
    fn draws(&self, seed: Option<u64>) -> Result<MasstreeDraws> {
        let keys = self.keys.to_key_gen(seed)?;
        let mut draws =
            MasstreeDraws::new(self.operation_selector(seed)?, Some(keys), self.random_data, seed);
        if let Some(sizes) = &self.value_size {
            draws.value_sizes = Some(sizes.to_generator(seed)?);
        }
        Ok(draws)
    }

    /// Validate `verify` and `verify_seed`, returning `Some((seed, expected_size))`
    /// when opt-in value verification is enabled.
    pub fn validate_verify(&self) -> Result<Option<(u64, usize)>> {
        if !self.verify {
            if self.verify_seed.is_some() {
                bail!("Masstree verify_seed requires verify = true");
            }
            return Ok(None);
        }
        let expected_size = match &self.value_size {
            Some(ValueSizeConfig::Fixed { size }) => *size,
            Some(_) => bail!("Masstree verify mode requires a fixed value_size"),
            None => self.keys.value_size(),
        };
        if let Some(insert) = &self.insert_phase {
            let (_, insert_size) = insert.resolve(&self.keys)?;
            if insert_size != expected_size {
                bail!(
                    "Masstree verify mode requires insert_phase.value_size ({insert_size}) to \
                     match expected value_size ({expected_size})"
                );
            }
        }
        Ok(Some((self.verify_seed.unwrap_or(0), expected_size)))
    }
    /// The selector of the measurement operations: `operation`, or the
    /// `operations` mix (default get)
    pub fn operation_selector(
        &self,
        seed: Option<u64>,
    ) -> Result<Box<dyn CommandSelector<MasstreeOp>>> {
        self.keys.validate()?;
        let operations =
            OperationsConfig::resolve(self.operation.as_deref(), self.operations.as_ref(), "get")?;
        operations.selector(&self.keys, seed, |name, params| self.parse_op(name, params))
    }

    /// Parse a Masstree operation; scan and put parameters default to the
    /// top-level `scan` and `put_columns`
    fn parse_op(&self, op: &str, params: Option<&MasstreeCommandParams>) -> Result<MasstreeOp> {
        let default = MasstreeCommandParams::default();
        let params = params.unwrap_or(&default);
        let name = op.to_lowercase();
        let allowed: &[&str] = match name.as_str() {
            "scan" => &["count", "fields"],
            "put" => &["columns"],
            _ => &[],
        };
        for (key, set) in [
            ("count", params.count.is_some()),
            ("fields", params.fields.is_some()),
            ("columns", params.columns.is_some()),
        ] {
            anyhow::ensure!(
                !set || allowed.contains(&key),
                "Masstree command {op} takes no parameter {key}"
            );
        }
        Ok(match name.as_str() {
            "get" => MasstreeOp::Get,
            "set" => MasstreeOp::Set,
            "put" => {
                let columns = params.columns.or(self.put_columns).unwrap_or(1);
                anyhow::ensure!(
                    (1..=u16::MAX as usize).contains(&columns),
                    "Masstree put columns must be in 1..=65535, got {columns}"
                );
                MasstreeOp::Put { columns: columns as u32 }
            }
            "remove" => MasstreeOp::Remove,
            "scan" => {
                let scan = self.scan.as_ref();
                let count = params.count.or(scan.map(|s| s.count)).unwrap_or(10);
                anyhow::ensure!(
                    (1..=i32::MAX as usize).contains(&count),
                    "Masstree scan count must be in 1..={}, got {count}",
                    i32::MAX
                );
                let fields = match (&params.fields, scan) {
                    (Some(fields), _) => fields.clone(),
                    (None, Some(scan)) => column_indices(&scan.fields)?,
                    (None, None) => Vec::new(),
                };
                MasstreeOp::Scan { count: count as u32, fields }
            }
            "checkpoint" => MasstreeOp::Checkpoint,
            _ => anyhow::bail!(
                "Unknown Masstree operation: {op}. Supported: get, set, put, remove, scan, checkpoint"
            ),
        })
    }
}

/// The column indices of the decimal strings `fields`
fn column_indices(fields: &[String]) -> Result<Vec<u32>> {
    fields
        .iter()
        .map(|field| {
            field
                .parse()
                .map_err(|_| anyhow::anyhow!("Masstree scan field {field:?} is not a column index"))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn config(json: serde_json::Value) -> MasstreeConfig {
        serde_json::from_value(json).unwrap()
    }

    fn op(json: serde_json::Value) -> Result<MasstreeOp> {
        let config = config(json);
        let mut selector = config.operation_selector(None)?;
        Ok(selector.next_command())
    }

    #[test]
    fn operations_and_params_parse_with_top_level_defaults() {
        let weighted = |command: serde_json::Value, top: serde_json::Value| {
            let mut config =
                json!({ "operations": { "strategy": "weighted", "commands": [command] } });
            config.as_object_mut().unwrap().extend(top.as_object().unwrap().clone());
            config
        };
        for (config, expected) in [
            (json!({}), MasstreeOp::Get),
            (json!({ "operation": "SET" }), MasstreeOp::Set),
            (json!({ "operation": "put" }), MasstreeOp::Put { columns: 1 }),
            (json!({ "operation": "put", "put_columns": 3 }), MasstreeOp::Put { columns: 3 }),
            (json!({ "operation": "remove" }), MasstreeOp::Remove),
            (json!({ "operation": "checkpoint" }), MasstreeOp::Checkpoint),
            (json!({ "operation": "scan" }), MasstreeOp::Scan { count: 10, fields: vec![] }),
            (
                json!({ "operation": "scan", "scan": { "count": 4, "fields": ["0", "2"] } }),
                MasstreeOp::Scan { count: 4, fields: vec![0, 2] },
            ),
            (
                weighted(
                    json!({ "name": "scan", "weight": 1.0, "params": { "count": 2, "fields": [1] } }),
                    json!({ "scan": { "count": 4 } }),
                ),
                MasstreeOp::Scan { count: 2, fields: vec![1] },
            ),
            (
                weighted(
                    json!({ "name": "put", "weight": 1.0, "params": { "columns": 2 } }),
                    json!({ "put_columns": 5 }),
                ),
                MasstreeOp::Put { columns: 2 },
            ),
        ] {
            assert_eq!(op(config.clone()).unwrap(), expected, "{config}");
        }
    }

    #[test]
    fn measurement_draws_ignore_warmup_and_preserve_handshake_and_sequences() {
        use crate::masstree::{CMD_GET, CMD_REPLACE};
        use crate::Protocol;
        let cfg = config(json!({
            "keys": {"strategy": "random", "max": 100, "value_size": 4, "prefix": "m:"},
            "key_size": 10,
            "insert_phase": {"key_count": 2},
            "operations": {"strategy": "weighted", "commands": [
                {"name": "get", "weight": 3},
                {"name": "set", "weight": 1, "keys": {
                    "strategy": "random", "max": 100000, "value_size": 4, "prefix": "m:"
                }}
            ]},
            "value_size": {"strategy": "per_command",
                "commands": {"set": {"distribution": "uniform", "min": 10, "max": 24}},
                "default": {"strategy": "fixed", "size": 4}
            },
            "random_data": true
        }));
        let reference = MasstreeConfig { insert_phase: None, ..cfg.clone() };
        let mut fresh = MasstreeProtocol::from_config(&reference, Some(77)).unwrap();
        fresh.mark_handshake_done(0);
        let expected: Vec<_> = (0..32).map(|_| fresh.next_request(0).data).collect();
        assert!(expected.iter().any(|data| data[7] == CMD_GET));
        let sets: Vec<_> = expected.iter().filter(|data| data[7] == CMD_REPLACE).collect();
        // The 10-byte key and value each use a one-byte string header here.
        assert!(sets.iter().any(|data| !data[9..19].starts_with(b"m:000000")));
        let value = &sets[0][20..];
        assert!((10..=24).contains(&value.len()) && value.iter().any(|&b| b != b'x'));
        assert!(sets.iter().any(|data| data.len() != sets[0].len()));

        for warmup in [32u16, 33] {
            let mut live = MasstreeProtocol::from_config(&cfg, Some(42)).unwrap();
            live.prepare_measurement(&cfg, 77).unwrap();
            assert!(live.next_request(0).metadata.is_setup);
            live.parse_response(0, b"\x95\x00\x0f\xc3\x00\xa3Bag").unwrap();
            for seq in 0..2 + warmup {
                assert_eq!(live.next_request(0).metadata.is_warmup, seq < 2);
            }
            live.on_measurement_start();
            assert!(!live.setup_pending(0) && !live.preload_pending(0));
            for (seq, data) in (2 + warmup..).zip(&expected) {
                let mut request = live.next_request(0);
                assert_eq!(request.request_id, (0, seq));
                assert_eq!(request.data[2..6], u32::from(seq).to_be_bytes());
                // Only the live sequence number differs from a fresh connection.
                request.data[2..6].copy_from_slice(&data[2..6]);
                assert_eq!(&request.data, data);
            }
        }
    }

    #[test]
    fn weighted_entries_with_the_same_opcode_keep_independent_key_cursors() {
        use crate::Protocol;
        let cfg = config(json!({
            "keys": {"strategy": "sequential", "start": 1000, "value_size": 64},
            "operations": {"strategy": "weighted", "commands": [
                {"name": "get", "weight": 1},
                {"name": "get", "weight": 1, "keys": {"strategy": "sequential", "start": 0, "value_size": 64}}
            ]}
        }));
        let mut proto = MasstreeProtocol::from_config(&cfg, Some(1501)).unwrap();
        let mut selector = cfg.operation_selector(Some(1501)).unwrap();
        let mut seen = [false; 2];
        for conn in [3, 4] {
            proto.mark_handshake_done(conn);
        }
        for conn in [3, 4].into_iter().cycle().take(100) {
            let op = selector.next_command();
            let key = selector.generate_key_for_command(&op).unwrap();
            seen[usize::from(key >= 1000)] = true;
            let request = proto.next_request(conn);
            assert_eq!(&request.data[9..], format!("key:{key}").as_bytes());
        }
        assert_eq!(seen, [true, true]);
    }

    #[test]
    fn invalid_operations_are_rejected() {
        for (config, error) in [
            (json!({ "operation": "cas" }), "Unknown Masstree operation: cas"),
            (
                json!({ "operation": "get", "operations": { "strategy": "fixed", "operation": "set" } }),
                "Set either operation or operations, not both",
            ),
            (
                json!({ "operations": { "strategy": "weighted", "commands": [
                    { "name": "get", "weight": 1.0, "params": { "count": 2 } }] } }),
                "Masstree command get takes no parameter count",
            ),
            (json!({ "operation": "scan", "scan": { "count": 0 } }), "scan count must be in"),
            (json!({ "operation": "put", "put_columns": 0 }), "put columns must be in"),
            (
                json!({ "operation": "scan", "scan": { "fields": ["name"] } }),
                "Masstree scan field \"name\" is not a column index",
            ),
        ] {
            let message =
                op(config.clone()).err().unwrap_or_else(|| panic!("{config}")).to_string();
            assert!(message.contains(error), "{config}: {message}");
        }
    }

    #[test]
    fn verify_config_validation() {
        // Default: disabled, ok
        assert_eq!(config(json!({})).validate_verify().unwrap(), None);

        // verify_seed without verify = true is rejected
        let err = MasstreeProtocol::from_config(&config(json!({ "verify_seed": 42 })), None)
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("verify_seed requires verify = true"), "{err}");

        // Non-fixed value_size with verify = true is rejected
        for vs in [
            json!({ "strategy": "uniform", "min": 16, "max": 64 }),
            json!({ "strategy": "normal", "mean": 64.0, "std_dev": 8.0, "min": 16, "max": 128 }),
            json!({ "strategy": "weighted", "sizes": [{ "size": 64, "weight": 1.0 }] }),
            json!({
                "strategy": "per_command",
                "commands": {},
                "default": { "strategy": "fixed", "size": 64 }
            }),
        ] {
            let cfg = config(json!({ "verify": true, "value_size": vs }));
            let err = MasstreeProtocol::from_config(&cfg, None).err().unwrap().to_string();
            assert!(err.contains("requires a fixed value_size"), "{vs}: {err}");
        }

        // Mismatched insert_phase.value_size is rejected
        let cfg = config(json!({
            "verify": true,
            "keys": { "strategy": "round-robin", "max": 16, "value_size": 64 },
            "insert_phase": { "key_count": 16, "value_size": 128 }
        }));
        let err = MasstreeProtocol::from_config(&cfg, None).err().unwrap().to_string();
        assert!(
            err.contains("insert_phase.value_size (128) to match expected value_size (64)"),
            "{err}"
        );

        // Fixed value_size overriding keys.value_size with mismatched implicit insert_phase
        let cfg = config(json!({
            "verify": true,
            "keys": { "strategy": "round-robin", "max": 16, "value_size": 64 },
            "value_size": { "strategy": "fixed", "size": 512 },
            "insert_phase": { "key_count": 16 }
        }));
        let err = MasstreeProtocol::from_config(&cfg, None).err().unwrap().to_string();
        assert!(
            err.contains("insert_phase.value_size (64) to match expected value_size (512)"),
            "{err}"
        );

        // Matching fixed value_size and insert_phase succeeds
        let cfg = config(json!({
            "verify": true,
            "verify_seed": 7,
            "keys": { "strategy": "round-robin", "max": 16, "value_size": 64 },
            "value_size": { "strategy": "fixed", "size": 512 },
            "insert_phase": { "key_count": 16, "value_size": 512 }
        }));
        assert_eq!(cfg.validate_verify().unwrap(), Some((7, 512)));
        assert!(MasstreeProtocol::from_config(&cfg, None).is_ok());

        // Matching keys.value_size with default verify_seed = 0 succeeds
        let cfg = config(json!({
            "verify": true,
            "keys": { "strategy": "round-robin", "max": 16, "value_size": 71 },
            "insert_phase": {}
        }));
        assert_eq!(cfg.validate_verify().unwrap(), Some((0, 71)));
        assert!(MasstreeProtocol::from_config(&cfg, None).is_ok());
    }
}
