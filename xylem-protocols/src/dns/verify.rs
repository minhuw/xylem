//! Exact wire check of one authoritative A answer after decoding and matching the query.

use super::{wire, DnsConfig, DnsNxdomain, InFlight, ParsedName};
use anyhow::{bail, ensure, Context, Result};
use std::net::Ipv4Addr;
use xylem_common::{ErrorReply, VerificationMismatch, VerificationReport};

pub(super) struct Verify {
    base: u32,
    ttl: u32,
    pub report: VerificationReport,
}

impl Verify {
    pub fn from_config(config: &DnsConfig) -> Result<Option<Self>> {
        if !config.verify {
            ensure!(
                config.verify_address_base.is_none() && config.verify_ttl.is_none(),
                "DNS verify_address_base and verify_ttl require verify = true"
            );
            return Ok(None);
        }
        let base = config.verify_address_base.context("DNS verify requires verify_address_base")?;
        let ttl = config.verify_ttl.context("DNS verify requires verify_ttl")?;
        ensure!(ttl <= i32::MAX as u32, "DNS verify_ttl exceeds 2147483647 (RFC 2181)");
        ensure!(!config.recursion_desired, "DNS verify requires recursion_desired = false");
        ensure!(config.edns.is_none(), "DNS verify does not support EDNS");
        ensure!(config.nxdomain == DnsNxdomain::Error, "DNS verify requires nxdomain = 'error'");
        Ok(Some(Self {
            base: base.into(),
            ttl,
            report: VerificationReport::default(),
        }))
    }

    pub fn check_name(&self, name: ParsedName<'_>) -> Result<()> {
        let ParsedName::Pattern { keys, .. } = name else {
            bail!("DNS verify requires a name pattern with keys");
        };
        let size = keys
            .to_keys_config()
            .keyspace_size()
            .context("DNS verify requires bounded keys")?;
        ensure!(
            size <= u64::from(u32::MAX - self.base) + 1,
            "DNS verify_address_base {} plus key {} exceeds the IPv4 address space",
            Ipv4Addr::from(self.base),
            size - 1
        );
        Ok(())
    }

    pub fn check(&mut self, query: &InFlight, message: &[u8]) -> Option<ErrorReply<'static>> {
        // The ID has already selected this query. Expect QR and AA alone,
        // one question, one answer, no authorities and no additional records.
        const HEADER: [u8; 10] = [0x84, 0, 0, 1, 0, 1, 0, 0, 0, 0];
        let address = self.base + query.key;
        let mut tail = [
            0, 1, 0, 1, // Question type A, class IN
            0xc0, 12, 0, 1, 0, 1, // Owner points to the question, A IN
            0, 0, 0, 0, 0, 4, // TTL and RDLENGTH
            0, 0, 0, 0, // IPv4 address
        ];
        tail[10..14].copy_from_slice(&self.ttl.to_be_bytes());
        tail[16..].copy_from_slice(&address.to_be_bytes());
        if message[2..wire::HEADER_LEN] == HEADER
            && message[wire::HEADER_LEN..].strip_prefix(query.name.as_ref()) == Some(&tail[..])
        {
            self.report.verified += 1;
            return None;
        }

        self.report.failures += 1;
        let error = ErrorReply::new("AnswerMismatch", "DNS answer mismatch");
        self.report.first_mismatch.get_or_insert_with(|| {
            let expected = [&message[..2], &HEADER, &query.name, &tail].concat();
            let offset = expected.iter().zip(message).take_while(|(a, b)| a == b).count();
            VerificationMismatch {
                kind: error.kind.to_string(),
                key: Some(query.key.to_string()),
                offset: offset as u64,
                expected: expected.get(offset).copied(),
                actual: message.get(offset).copied(),
                expected_len: Some(expected.len()),
                actual_len: Some(message.len()),
                detail: format!(
                    "Expected one authoritative A answer {} with TTL {}",
                    Ipv4Addr::from(address),
                    self.ttl
                ),
            }
        });
        Some(error)
    }
}
