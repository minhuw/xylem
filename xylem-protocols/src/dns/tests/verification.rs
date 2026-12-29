use super::*;
use std::net::Ipv4Addr;

fn verified() -> DnsConfig {
    DnsConfig {
        names: vec![pattern("h{key}.example.test.", DnsKeysConfig::RoundRobin { max: 3 })],
        recursion_desired: false,
        verify: true,
        verify_address_base: Some(Ipv4Addr::new(10, 0, 0, 0)),
        verify_ttl: Some(300),
        ..DnsConfig::default()
    }
}

fn answer(query: &[u8], addr: [u8; 4]) -> Vec<u8> {
    let mut bytes = reply(query, 0x0400, 0);
    let at = bytes.len() - 4;
    bytes[at..].copy_from_slice(&addr);
    bytes
}

#[test]
fn fragmented_and_coalesced_answers_follow_connection_and_id() {
    let mut dns = DnsProtocol::from_config(&verified(), None).unwrap();
    let mut next = |conn, key| {
        let request = dns.next_request(conn);
        assert_eq!(question(message(&request)), (format!("h{key}"), 1));
        framed(&answer(message(&request), [10, 0, 0, key]))
    };
    let first = next(0, 0);
    let other = next(1, 1);
    let last = next(0, 2);
    for end in 0..last.len() {
        assert_eq!(dns.parse_response(0, &last[..end]).unwrap(), Parsed::Incomplete);
    }
    assert_eq!(dns.verification_report(), Some(VerificationReport::default()));
    let both = [&last[..], &first].concat();
    assert_eq!(dns.parse_response(0, &both).unwrap(), Parsed::ok(last.len(), (0, 1)));
    assert_eq!(dns.parse_response(1, &other).unwrap(), Parsed::ok(other.len(), (1, 0)));
    assert_eq!(
        dns.parse_response(0, &both[last.len()..]).unwrap(),
        Parsed::ok(first.len(), (0, 0))
    );
    assert_eq!(
        dns.verification_report(),
        Some(VerificationReport { verified: 3, ..Default::default() })
    );
}

#[test]
fn swapped_addresses_fail_twice_and_report_the_first_difference() {
    let mut dns = DnsProtocol::from_config(&verified(), None).unwrap();
    let a = dns.next_request(0);
    let b = dns.next_request(0);
    for (request, host) in [(&b, 0), (&a, 1)] {
        let data = framed(&answer(message(request), [10, 0, 0, host]));
        assert_eq!(
            dns.parse_response(0, &data).unwrap(),
            Parsed::error(
                data.len(),
                request.request_id,
                ErrorReply::new("AnswerMismatch", "DNS answer mismatch")
            )
        );
        assert!(dns.parse_response(0, &data).is_err(), "the reply freed the ID");
    }
    let report = dns.verification_report().unwrap();
    assert_eq!((report.verified, report.failures), (0, 2));
    let first = report.first_mismatch.unwrap();
    assert_eq!(first.key.as_deref(), Some("1"));
    let len = message(&b).len() + 16;
    assert_eq!(first.offset, (len - 1) as u64, "offset within the DNS message");
    assert_eq!((first.expected, first.actual), (Some(1), Some(0)));
    assert_eq!((first.expected_len, first.actual_len), (Some(len), Some(len)));
    assert!(first.detail.contains("10.0.0.1"));
    let pending = dns.next_request(0);
    dns.reset_verification();
    assert_eq!(dns.verification_report(), Some(VerificationReport::default()));
    let data = framed(&answer(message(&pending), [10, 0, 0, 2]));
    assert_eq!(dns.parse_response(0, &data).unwrap(), Parsed::ok(data.len(), (0, 2)));
    assert_eq!(dns.verification_report().unwrap().verified, 1);
    dns.reset();
    assert_eq!(dns.verification_report(), Some(VerificationReport::default()));
    assert_eq!(dns.next_request(0).data, a.data);
}

#[test]
fn well_formed_but_inexact_replies_fail_only_with_verification() {
    let request = DnsProtocol::from_config(&verified(), None).unwrap().next_request(0);
    let good = answer(message(&request), [10, 0, 0, 0]);
    let rr = message(&request).len();
    let mut bad = vec![];
    for (at, byte) in [
        (2, 0x80),     // AA absent
        (2, 0x85),     // RD echoed despite the query
        (3, 0x80),     // RA set
        (13, b'H'),    // Matching question, different case
        (rr + 1, 15),  // Pointer to a different label
        (rr + 3, 28),  // Type
        (rr + 5, 3),   // Class
        (rr + 9, 45),  // TTL 301
        (rr + 12, 11), // Wrong address
    ] {
        let mut bytes = good.clone();
        bytes[at] = byte;
        bad.push(bytes);
    }
    let mut uncompressed = good.clone();
    uncompressed.splice(rr..rr + 2, good[12..rr - 4].iter().copied());
    bad.push(uncompressed);
    let mut short = good[..good.len() - 1].to_vec();
    short[rr + 11] = 3;
    bad.push(short);
    let mut empty = good[..rr].to_vec();
    empty[7] = 0;
    bad.push(empty);
    for count in [7, 9, 11] {
        let mut extra = good.clone();
        extra[count] += 1;
        extra.extend_from_slice(&good[rr..]);
        bad.push(extra);
    }
    for bytes in bad {
        let data = framed(&bytes);
        for enabled in [true, false] {
            let mut config = verified();
            if !enabled {
                config.verify = false;
                config.verify_address_base = None;
                config.verify_ttl = None;
            }
            let mut dns = DnsProtocol::from_config(&config, None).unwrap();
            dns.next_request(0);
            let parsed = dns.parse_response(0, &data).unwrap();
            if enabled {
                assert!(matches!(parsed, Parsed::Complete { error: Some(_), .. }), "{bytes:?}");
                let report = dns.verification_report().unwrap();
                assert_eq!((report.verified, report.failures), (0, 1));
                let first = report.first_mismatch.unwrap();
                let at = good.iter().zip(&bytes).position(|(a, b)| a != b).unwrap();
                assert_eq!(first.offset, at as u64);
                assert_eq!(first.actual_len, Some(bytes.len()));
            } else {
                assert_eq!(parsed, Parsed::ok(data.len(), (0, 0)));
                assert_eq!(dns.verification_report(), None);
            }
        }
    }
}

#[test]
fn malformed_or_unmatched_messages_do_not_consume_the_query_or_count() {
    for framing in [DnsFraming::Stream, DnsFraming::Datagram] {
        let mut dns = DnsProtocol::from_config(&verified(), None).unwrap().with_framing(framing);
        let request = dns.next_request(0);
        let wrap = |bytes: &[u8]| match framing {
            DnsFraming::Stream => framed(bytes),
            DnsFraming::Datagram => bytes.to_vec(),
        };
        let query = if framing == DnsFraming::Stream {
            message(&request)
        } else {
            &request.data
        };
        let good = answer(query, [10, 0, 0, 0]);
        let mut trailing = good.clone();
        trailing.push(0);
        for bad in [query, &good[..11], &good[..good.len() - 1], &trailing] {
            assert!(dns.parse_response(0, &wrap(bad)).is_err());
        }
        for at in [1, 14, query.len() - 3, query.len() - 1] {
            let mut other = good.clone();
            other[at] ^= 1;
            let data = wrap(&other);
            let parsed = dns.parse_response(0, &data);
            match framing {
                DnsFraming::Datagram => assert_eq!(parsed.unwrap(), Parsed::Absorbed(data.len())),
                DnsFraming::Stream => assert!(parsed.is_err()),
            }
        }
        assert_eq!(dns.verification_report(), Some(VerificationReport::default()));
        let data = wrap(&good);
        assert_eq!(dns.parse_response(0, &data).unwrap(), Parsed::ok(data.len(), (0, 0)));
        assert_eq!(dns.verification_report().unwrap().verified, 1);
    }
}

#[test]
fn truncated_and_error_replies_keep_their_names_and_fail_verification() {
    let mut dns = DnsProtocol::from_config(&verified(), None).unwrap();
    for (flags, kind) in [(FLAG_TC, "TC"), (3, "NXDOMAIN"), (2, "SERVFAIL"), (1, "FORMERR")] {
        let request = dns.next_request(0);
        let mut bytes = answer(message(&request), [10, 0, 0, request.request_id.1 as u8 % 3]);
        bytes[2..4].copy_from_slice(&(0x8400 | flags).to_be_bytes());
        if kind == "FORMERR" {
            bytes.truncate(12);
            bytes[4..].fill(0);
        }
        let data = framed(&bytes);
        let Parsed::Complete { error: Some(error), .. } = dns.parse_response(0, &data).unwrap()
        else {
            panic!("expected {kind}");
        };
        assert_eq!(error.kind, kind);
    }
    let report = dns.verification_report().unwrap();
    assert_eq!((report.verified, report.failures), (0, 4));
}

#[test]
fn configured_address_and_ttl_apply_to_query_pairs_and_carry_across_octets() {
    let mut config = verified();
    config.names.clear();
    config.queries = vec![DnsQueryConfig {
        name: None,
        pattern: Some("a{key}b.other.test".into()),
        keys: Some(DnsKeysConfig::RoundRobin { max: 2 }),
        qtype: "TYPE1".into(),
        weight: 1.0,
    }];
    config.verify_address_base = Some(Ipv4Addr::new(192, 0, 255, 255));
    config.verify_ttl = Some(0x01020304);
    let mut dns = DnsProtocol::from_config(&config, None).unwrap();
    for address in [[192, 0, 255, 255], [192, 1, 0, 0]] {
        let request = dns.next_request(0);
        let mut bytes = answer(message(&request), address);
        let ttl = message(&request).len() + 6;
        bytes[ttl..ttl + 4].copy_from_slice(&[1, 2, 3, 4]);
        let data = framed(&bytes);
        assert_eq!(
            dns.parse_response(0, &data).unwrap(),
            Parsed::ok(data.len(), request.request_id)
        );
    }
    assert_eq!(dns.verification_report().unwrap().verified, 2);
}

#[test]
fn verification_checks_the_last_key_without_wrapping() {
    let mut config = verified();
    config.verify_address_base = Some(Ipv4Addr::new(255, 255, 255, 254));
    config.names[0].keys = Some(DnsKeysConfig::RoundRobin { max: 2 });
    let mut dns = DnsProtocol::from_config(&config, None).unwrap();
    for last in [254, 255, 254] {
        let request = dns.next_request(0);
        let data = framed(&answer(message(&request), [255, 255, 255, last]));
        assert_eq!(
            dns.parse_response(0, &data).unwrap(),
            Parsed::ok(data.len(), request.request_id)
        );
    }
    for keys in [
        DnsKeysConfig::RoundRobin { max: 3 },
        DnsKeysConfig::Random { max: u64::MAX },
        DnsKeysConfig::Zipfian { n: 3, theta: 0.9 },
        DnsKeysConfig::Gaussian { max: 3, mean_pct: 0.5, std_dev_pct: 0.1 },
    ] {
        config.names[0].keys = Some(keys);
        let error = config.validate().unwrap_err();
        assert!(format!("{error:#}").contains("IPv4 address space"));
    }
}

#[test]
fn verification_accepts_the_entire_range_from_the_base_through_ipv4_broadcast() {
    for (base, max) in [
        (Ipv4Addr::UNSPECIFIED, 1u64 << 32),
        (Ipv4Addr::new(0, 0, 0, 1), u64::from(u32::MAX)),
    ] {
        let mut config = verified();
        config.verify_address_base = Some(base);
        config.names[0].keys = Some(DnsKeysConfig::Random { max });
        DnsProtocol::from_config(&config, Some(1)).unwrap();
        config.names[0].keys = Some(DnsKeysConfig::RoundRobin { max });
        let mut dns = DnsProtocol::from_config(&config, None).unwrap();

        // Jump to the last key instead of issuing billions of queries.
        let Questions::Independent { names, .. } = &mut dns.questions.active else {
            unreachable!()
        };
        let NameSource::Pattern {
            keys: KeyGeneration::RoundRobin { current, .. },
            ..
        } = &mut names.items[0]
        else {
            unreachable!()
        };
        *current = max - 1;
        for (key, address) in [(max - 1, Ipv4Addr::BROADCAST), (0, base)] {
            let request = dns.next_request(0);
            assert_eq!(question(message(&request)), (format!("h{key}"), 1));
            let data = framed(&answer(message(&request), address.octets()));
            assert_eq!(
                dns.parse_response(0, &data).unwrap(),
                Parsed::ok(data.len(), request.request_id)
            );
        }
        assert_eq!(dns.verification_report().unwrap().verified, 2);

        for keys in [
            DnsKeysConfig::Random { max: max + 1 },
            DnsKeysConfig::RoundRobin { max: max + 1 },
        ] {
            config.names[0].keys = Some(keys);
            let error = config.validate().unwrap_err();
            assert!(format!("{error:#}").contains("IPv4 address space"));
        }
    }
}

#[test]
fn incompatible_settings_are_rejected_before_the_first_query() {
    use serde_json::json;
    for (change, reason) in [
        (json!({"verify":false,"verify_ttl":null}), "require verify = true"),
        (json!({"verify":false,"verify_address_base":null}), "require verify = true"),
        (json!({"verify_address_base":null}), "requires verify_address_base"),
        (json!({"verify_ttl":null}), "requires verify_ttl"),
        (json!({"verify_ttl":2147483648u32}), "verify_ttl exceeds"),
        (json!({"recursion_desired":true}), "recursion_desired = false"),
        (json!({"edns":{}}), "EDNS"),
        (json!({"nxdomain":"success"}), "nxdomain"),
        (json!({"names":[{"name":"a.test"}]}), "name pattern"),
        (
            json!({"names":[{"pattern":"{key}", "keys":{"strategy":"sequential"}}]}),
            "bounded keys",
        ),
        (json!({"qtypes":[{"qtype":"A"},{"qtype":"AAAA"}]}), "only A"),
        (json!({"names":[], "queries":[{"name":"a.test", "qtype":"A"}]}), "name pattern"),
        (
            json!({"names":[], "queries":[{"pattern":"{key}", "keys":{"strategy":"random","max":9}, "qtype":"TXT"}]}),
            "only A",
        ),
    ] {
        let mut config = serde_json::to_value(verified()).unwrap();
        for (key, value) in change.as_object().unwrap() {
            config[key] = value.clone();
        }
        let config: DnsConfig = serde_json::from_value(config).unwrap();
        let error = config.validate().unwrap_err();
        assert!(format!("{error:#}").contains(reason), "{change}: {error:#}");
        assert!(DnsProtocol::from_config(&config, None).is_err());
    }
    for invalid in [json!({"verify_address_base":"::1"}), json!({"verify_ttl": -1})] {
        assert!(serde_json::from_value::<DnsConfig>(invalid).is_err());
    }
}
