//! Config-aware Redis construction.
use crate::configs::{RedisConfig, RedisOperationsConfig};
use crate::redis::{ConnectionSetup, RedisDraws, RedisOp, RedisProtocol};
use crate::{CommandSelector, FixedCommandSelector};
use anyhow::Result;

impl RedisConfig {
    fn draws(&self, seed: Option<u64>) -> Result<RedisDraws> {
        let mut draws = RedisDraws::new(
            self.command_selector(seed)?,
            Some(self.keys.to_key_gen(seed)?),
            self.random_data,
            seed,
        );
        if let Some(sizes) = &self.value_size {
            draws.value_sizes = Some(sizes.to_generator(seed)?);
        }
        Ok(draws)
    }

    /// Build a selector, honoring command parameters and per-command key distributions.
    /// A per-command key override uses the protocol's prefix and value size settings.
    pub fn command_selector(&self, seed: Option<u64>) -> Result<Box<dyn CommandSelector<RedisOp>>> {
        self.keys.validate()?;
        match &self.operations {
            None => Ok(Box::new(FixedCommandSelector::new(RedisOp::Get))),
            Some(RedisOperationsConfig::Fixed { operation }) => {
                Ok(Box::new(FixedCommandSelector::new(parse_redis_operation(operation, None)?)))
            }
            Some(RedisOperationsConfig::Weighted { commands }) => {
                let commands = commands
                    .iter()
                    .map(|cmd| {
                        let op = parse_redis_operation(&cmd.name, cmd.params.as_ref())?;
                        Ok((op, cmd.weight, cmd.keys.as_ref()))
                    })
                    .collect::<Result<Vec<_>>>()?;
                crate::workload::selector::weighted_selector(commands, &self.keys, seed)
            }
        }
    }
}

impl RedisConfig {
    /// Validate the connection setup fields (auth, db, resp) and build the
    /// setup sequence. Reads the password from the environment when
    /// `auth.password_env` is set.
    pub fn connection_setup(&self) -> Result<ConnectionSetup> {
        let auth = match &self.auth {
            Some(auth) => Some((auth.username.clone(), auth.resolve_password()?)),
            None => None,
        };
        ConnectionSetup::new(auth, self.db, self.resp)
    }
}

impl RedisProtocol {
    /// Construct a standalone Redis workload from all supported configuration fields.
    pub fn from_config(config: &RedisConfig, seed: Option<u64>) -> Result<Self> {
        let mut protocol = Self::with_draws(
            config.draws(seed)?,
            config.keys.value_size(),
            config.keys.prefix().to_string(),
        );
        if let Some(insert) = &config.insert_phase {
            let (count, size) = insert.resolve(&config.keys)?;
            protocol = protocol.with_insert_phase(count, size);
        }
        Ok(protocol.with_connection_setup(config.connection_setup()?))
    }

    /// Before each load's warmup, prepare fresh request draws using the original
    /// configuration and the load's measurement seed. Setup and preload stay live.
    pub fn prepare_measurement(&mut self, config: &RedisConfig, seed: u64) -> Result<()> {
        self.draws.prepare(config.draws(Some(seed))?);
        Ok(())
    }
}

fn parse_redis_operation(
    cmd: &str,
    params: Option<&crate::RedisCommandParams>,
) -> anyhow::Result<crate::RedisOp> {
    if let Some(params) = params {
        let matches = matches!(
            (cmd.to_ascii_uppercase().as_str(), params),
            ("MGET", crate::RedisCommandParams::MGet { .. })
                | ("WAIT", crate::RedisCommandParams::Wait { .. })
                | ("SCAN", crate::RedisCommandParams::Scan { .. })
                // SCAN params with only `count` take the MGET shape, tried first
                | ("SCAN", crate::RedisCommandParams::MGet { .. })
                | ("CUSTOM", crate::RedisCommandParams::Custom { .. })
        );
        anyhow::ensure!(matches, "Parameters do not match Redis command {cmd}");
    }
    match cmd.to_uppercase().as_str() {
        "GET" => Ok(crate::RedisOp::Get),
        "SET" => Ok(crate::RedisOp::Set),
        "INCR" => Ok(crate::RedisOp::Incr),
        "MGET" => {
            let count = match params {
                Some(crate::RedisCommandParams::MGet { count }) => *count,
                _ => 10, // Default to 10 keys if not specified
            };
            Ok(crate::RedisOp::MGet { count })
        }
        "WAIT" => {
            let (num_replicas, timeout_ms) = match params {
                Some(crate::RedisCommandParams::Wait { num_replicas, timeout_ms }) => {
                    (*num_replicas, *timeout_ms)
                }
                _ => (1, 1000), // Default: 1 replica, 1000ms timeout
            };
            Ok(crate::RedisOp::Wait { num_replicas, timeout_ms })
        }
        "SETEX" => Ok(crate::RedisOp::SetEx { ttl_seconds: 3600 }),
        "SETRANGE" => Ok(crate::RedisOp::SetRange { offset: 0 }),
        "GETRANGE" => Ok(crate::RedisOp::GetRange { offset: 0, end: -1 }),
        "SCAN" => {
            let (cursor, count, pattern) = match params {
                Some(crate::RedisCommandParams::Scan { cursor, count, pattern }) => {
                    (*cursor, *count, pattern.clone())
                }
                Some(crate::RedisCommandParams::MGet { count }) => (0, Some(*count), None),
                _ => (0, None, None),
            };
            Ok(crate::RedisOp::Scan { cursor, count, pattern })
        }
        "MULTI" => Ok(crate::RedisOp::Multi),
        "EXEC" => Ok(crate::RedisOp::Exec),
        "DISCARD" => Ok(crate::RedisOp::Discard),
        "CUSTOM" => {
            // Custom command requires a template in params
            let template_str = match params {
                Some(crate::RedisCommandParams::Custom { template }) => template.clone(),
                _ => {
                    anyhow::bail!(
                        "Custom command requires params.template. Example: \
                         {{ name = \"custom\", params = {{ template = \"HSET myhash __key__ __data__\" }} }}"
                    )
                }
            };
            let template = crate::CommandTemplate::parse(&template_str)?;
            Ok(crate::RedisOp::Custom(template))
        }
        _ => anyhow::bail!(
            "Unknown Redis command: {}. Supported: GET, SET, INCR, MGET, WAIT, \
             SETEX, SETRANGE, GETRANGE, SCAN, MULTI, EXEC, DISCARD, CUSTOM",
            cmd
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::configs::{KeysConfig, RedisCommandWeight};
    use crate::Protocol;

    #[test]
    fn measurement_draws_ignore_warmup_and_preserve_setup_and_sequences() {
        let config: RedisConfig = serde_json::from_value(serde_json::json!({
            "db": 3,
            "insert_phase": {"key_count": 2},
            "keys": {"strategy": "random", "max": 100, "value_size": 4, "prefix": "r:"},
            "operations": {"strategy": "weighted", "commands": [
                {"name": "get", "weight": 3},
                {"name": "set", "weight": 1, "keys": {
                    "strategy": "sequential", "start": 1000, "value_size": 4, "prefix": "r:"
                }}
            ]},
            "value_size": {"strategy": "per_command",
                "commands": {"set": {"distribution": "uniform", "min": 10, "max": 24}},
                "default": {"strategy": "fixed", "size": 4}
            },
            "random_data": true
        }))
        .unwrap();
        let select_db = |proto: &mut RedisProtocol| {
            assert!(proto.next_request(0).metadata.is_setup);
            assert_eq!(proto.parse_response(0, b"+OK\r\n").unwrap(), crate::Parsed::ok(5, (0, 0)));
        };
        let reference = RedisConfig { insert_phase: None, ..config.clone() };
        let mut fresh = RedisProtocol::from_config(&reference, Some(77)).unwrap();
        select_db(&mut fresh);
        let expected: Vec<_> = (0..32).map(|_| fresh.next_request(0).data).collect();
        let sets: Vec<_> = expected.iter().filter(|data| data.starts_with(b"*3")).collect();
        assert!(!sets.is_empty() && sets.len() < expected.len());
        assert!(sets[0].starts_with(b"*3\r\n$3\r\nSET\r\n$6\r\nr:1000\r\n"));
        let value = std::str::from_utf8(sets[0]).unwrap().split("\r\n").nth(6).unwrap();
        assert!((10..=24).contains(&value.len()) && value.bytes().any(|b| b != b'x'));
        assert!(sets.iter().any(|data| data.len() != sets[0].len()));

        for warmup in [32u64, 33] {
            let mut live = RedisProtocol::from_config(&config, Some(42)).unwrap();
            live.prepare_measurement(&config, 77).unwrap();
            select_db(&mut live);
            for seq in 1..=2 + warmup {
                assert_eq!(live.next_request(0).metadata.is_warmup, seq <= 2);
            }
            live.on_measurement_start();
            assert!(!live.setup_pending(0) && !live.preload_pending(0));
            for (seq, data) in (3 + warmup..).zip(&expected) {
                let request = live.next_request(0);
                assert_eq!(request.request_id, (0, seq));
                assert_eq!(&request.data, data);
            }
            // The first preload acknowledgement is still due, even after more sends.
            assert_eq!(live.parse_response(0, b"+OK\r\n").unwrap(), crate::Parsed::ok(5, (0, 1)));
        }
    }

    #[test]
    fn each_load_resumes_warmup_and_starts_fresh_global_keys() {
        let config = RedisConfig::default();
        let mut live = RedisProtocol::from_config(&config, Some(42)).unwrap();
        let mut warmup = RedisProtocol::from_config(&config, Some(42)).unwrap();
        for seed in [77, 78] {
            live.prepare_measurement(&config, seed).unwrap();
            assert_eq!(live.next_request(0).data, warmup.next_request(0).data);
            live.on_measurement_start();
            let mut fresh = RedisProtocol::from_config(&config, Some(seed)).unwrap();
            assert_eq!(live.next_request(0).data, fresh.next_request(0).data);
            live.next_request(0);
        }
    }

    #[test]
    fn test_from_config_default() {
        let protocol = RedisProtocol::from_config(&RedisConfig::default(), None).unwrap();
        assert_eq!(Protocol::name(&protocol), "redis");
    }

    #[test]
    fn test_from_config_with_set_command() {
        let config = RedisConfig {
            operations: Some(RedisOperationsConfig::Fixed { operation: "SET".to_string() }),
            ..Default::default()
        };
        let protocol = RedisProtocol::from_config(&config, None).unwrap();
        assert_eq!(Protocol::name(&protocol), "redis");
    }

    #[test]
    fn test_from_config_with_weighted_commands() {
        let config = RedisConfig {
            operations: Some(RedisOperationsConfig::Weighted {
                commands: vec![
                    RedisCommandWeight {
                        name: "GET".to_string(),
                        weight: 0.8,
                        params: None,
                        keys: None,
                    },
                    RedisCommandWeight {
                        name: "SET".to_string(),
                        weight: 0.2,
                        params: None,
                        keys: None,
                    },
                ],
            }),
            ..Default::default()
        };
        let protocol = RedisProtocol::from_config(&config, None).unwrap();
        assert_eq!(Protocol::name(&protocol), "redis");
    }

    fn auth(username: Option<&str>, password: Option<&str>, env: Option<&str>) -> RedisConfig {
        RedisConfig {
            auth: Some(crate::RedisAuthConfig {
                username: username.map(str::to_string),
                password: password.map(str::to_string),
                password_env: env.map(str::to_string),
            }),
            ..Default::default()
        }
    }

    #[test]
    fn connection_setup_from_config() {
        let first_request = |config: &RedisConfig| {
            RedisProtocol::from_config(config, None).unwrap().next_request(0)
        };
        let request = first_request(&auth(None, Some("pw"), None));
        assert_eq!(
            request,
            crate::Request::setup(b"*2\r\n$4\r\nAUTH\r\n$2\r\npw\r\n".to_vec(), (0, 0))
        );

        // Cargo sets CARGO_PKG_NAME for the test process
        let request = first_request(&auth(Some("bench"), None, Some("CARGO_PKG_NAME")));
        let expected = b"*3\r\n$4\r\nAUTH\r\n$5\r\nbench\r\n$15\r\nxylem-protocols\r\n";
        assert_eq!(request, crate::Request::setup(expected.to_vec(), (0, 0)));

        let config = RedisConfig {
            db: Some(3),
            resp: Some(3),
            ..Default::default()
        };
        assert_eq!(config.connection_setup().unwrap().step_names(), ["SELECT", "HELLO"]);
        assert!(first_request(&config).metadata.is_setup);
        assert!(!first_request(&RedisConfig::default()).metadata.is_warmup);
    }

    #[test]
    fn connection_setup_validation_errors_never_show_the_password() {
        for (config, expected) in [
            (
                auth(None, None, Some("XYLEM_TEST_UNSET_REDIS_PASSWORD")),
                "Redis auth.password_env: environment variable XYLEM_TEST_UNSET_REDIS_PASSWORD \
                 is not set",
            ),
            (auth(None, None, Some("")), "Redis auth.password_env must not be empty"),
            (
                auth(None, Some("s3cret"), Some("X")),
                "Redis auth sets both password and password_env; set exactly one",
            ),
            (
                auth(Some("bench"), None, None),
                "Redis auth needs a password or password_env; set exactly one",
            ),
            (
                RedisConfig { resp: Some(0), ..Default::default() },
                "Redis resp must be 2 or 3, got 0",
            ),
            (
                RedisConfig { db: Some(u32::MAX), ..Default::default() },
                "Redis db must be at most 2147483647, got 4294967295",
            ),
        ] {
            let err = config.connection_setup().unwrap_err().to_string();
            assert_eq!(err, expected);
            assert!(RedisProtocol::from_config(&config, None).is_err());
        }
        let debug = format!("{:?}", auth(Some("bench"), Some("s3cret"), None));
        assert!(debug.contains("bench") && debug.contains("<redacted>"), "{debug}");
        assert!(!debug.contains("s3cret"), "{debug}");
    }

    #[test]
    fn auth_config_accepts_exactly_the_documented_fields() {
        let config: RedisConfig = serde_json::from_value(serde_json::json!({
            "auth": { "username": "bench", "password_env": "REDIS_PASSWORD" },
            "db": 3,
            "resp": 3,
        }))
        .unwrap();
        let auth = config.auth.unwrap();
        assert_eq!(auth.username.as_deref(), Some("bench"));
        assert_eq!(auth.password_env.as_deref(), Some("REDIS_PASSWORD"));
        assert_eq!((config.db, config.resp), (Some(3), Some(3)));
        let unknown = serde_json::json!({ "auth": { "user": "bench", "password": "pw" } });
        assert!(serde_json::from_value::<RedisConfig>(unknown).is_err());
        let negative = serde_json::json!({ "db": -1 });
        assert!(serde_json::from_value::<RedisConfig>(negative).is_err());
    }

    #[test]
    fn test_custom_template_params_from_profile_json() {
        let config: RedisConfig = serde_json::from_str(
            r#"{
                "keys": { "strategy": "sequential", "start": 7, "value_size": 3 },
                "operations": {
                    "strategy": "weighted",
                    "commands": [
                        { "name": "custom", "weight": 1.0,
                          "params": { "template": "HSET users __key__ __data__" } }
                    ]
                }
            }"#,
        )
        .unwrap();
        let mut protocol = RedisProtocol::from_config(&config, None).unwrap();
        assert_eq!(
            protocol.next_request(0).data,
            b"*4\r\n$4\r\nHSET\r\n$5\r\nusers\r\n$5\r\nkey:7\r\n$3\r\nxxx\r\n"
        );
    }

    /// Every params form the book and the bundled profiles show, and every
    /// command without params, parses to its command
    #[test]
    fn documented_command_params_parse_to_their_command() {
        use crate::{CommandTemplate, RedisOp};
        use serde_json::json;
        let op = |command: serde_json::Value| -> Result<RedisOp> {
            let command: RedisCommandWeight = serde_json::from_value(command)?;
            parse_redis_operation(&command.name, command.params.as_ref())
        };
        let template = "ZADD leaderboard __value_size__ __key__";
        let scan = |count, pattern: Option<&str>| RedisOp::Scan {
            cursor: 0,
            count,
            pattern: pattern.map(str::to_string),
        };
        for (params, name, expected) in [
            (
                json!({ "template": template }),
                "custom",
                RedisOp::Custom(CommandTemplate::parse(template).unwrap()),
            ),
            (
                json!({ "cursor": 0, "count": 100, "pattern": "key:*" }),
                "scan",
                scan(Some(100), Some("key:*")),
            ),
            (json!({ "count": 100 }), "scan", scan(Some(100), None)),
            (json!({ "pattern": "key:*" }), "scan", scan(None, Some("key:*"))),
            (json!({}), "scan", scan(None, None)),
            (json!({ "count": 10 }), "mget", RedisOp::MGet { count: 10 }),
            (json!({ "count": 5 }), "MGET", RedisOp::MGet { count: 5 }),
            (
                json!({ "num_replicas": 2, "timeout_ms": 1000 }),
                "wait",
                RedisOp::Wait { num_replicas: 2, timeout_ms: 1000 },
            ),
        ] {
            let command = json!({ "name": name, "weight": 1.0, "params": params });
            assert_eq!(op(command.clone()).unwrap(), expected, "{command}");
        }
        for (name, expected) in [
            ("get", RedisOp::Get),
            ("set", RedisOp::Set),
            ("incr", RedisOp::Incr),
            ("mget", RedisOp::MGet { count: 10 }),
            ("wait", RedisOp::Wait { num_replicas: 1, timeout_ms: 1000 }),
            ("setex", RedisOp::SetEx { ttl_seconds: 3600 }),
            ("setrange", RedisOp::SetRange { offset: 0 }),
            ("getrange", RedisOp::GetRange { offset: 0, end: -1 }),
            ("scan", scan(None, None)),
            ("multi", RedisOp::Multi),
            ("exec", RedisOp::Exec),
            ("discard", RedisOp::Discard),
        ] {
            assert_eq!(op(json!({ "name": name, "weight": 1.0 })).unwrap(), expected, "{name}");
        }
    }

    /// `RedisCommandParams::keys` lists exactly the keys each command parses
    #[test]
    fn params_keys_are_the_keys_each_command_takes() {
        use crate::RedisCommandParams;
        let commands = [
            "get", "set", "incr", "mget", "wait", "setex", "setrange", "getrange", "scan", "multi",
            "exec", "discard", "custom",
        ];
        for name in commands {
            let keys = RedisCommandParams::keys(name).unwrap();
            if keys.is_empty() {
                let params = RedisCommandParams::MGet { count: 1 };
                assert!(parse_redis_operation(name, Some(&params)).is_err(), "{name}");
                continue;
            }
            let params: serde_json::Map<String, serde_json::Value> = keys
                .iter()
                .map(|&key| {
                    let value = match key {
                        "template" => serde_json::json!("GET __key__"),
                        "pattern" => serde_json::json!("key:*"),
                        _ => serde_json::json!(1),
                    };
                    (key.to_string(), value)
                })
                .collect();
            let params: RedisCommandParams = serde_json::from_value(params.into()).unwrap();
            parse_redis_operation(name, Some(&params)).unwrap();
        }
        assert_eq!(RedisCommandParams::keys("SCAN"), RedisCommandParams::keys("scan"));
        assert!(RedisCommandParams::keys("del").is_none());
    }

    #[test]
    fn test_invalid_command() {
        let config = RedisConfig {
            operations: Some(RedisOperationsConfig::Fixed { operation: "INVALID".to_string() }),
            ..Default::default()
        };
        assert!(RedisProtocol::from_config(&config, None).is_err());
    }

    #[test]
    fn test_validate_keys_config() {
        // Valid random
        let keys = KeysConfig::Random {
            max: 1000,
            value_size: 64,
            prefix: "key:".to_string(),
        };
        assert!(keys.validate().is_ok());

        // Invalid: zero max
        let keys = KeysConfig::Random {
            max: 0,
            value_size: 64,
            prefix: "key:".to_string(),
        };
        assert!(keys.validate().is_err());

        // Invalid: zero value_size
        let keys = KeysConfig::Random {
            max: 1000,
            value_size: 0,
            prefix: "key:".to_string(),
        };
        assert!(keys.validate().is_err());
    }
}
