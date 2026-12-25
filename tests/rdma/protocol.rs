//! The RDMA test server's protocol part: HTTP GETs and Redis commands, answered
//! without looking anything up
//!
//! An HTTP body is `BODY_BYTES` of the pattern xylem's `verify = true` checks
//! (book/src/guide/protocols/http.md), more than 128 KiB. A Redis answer is a
//! 64-byte bulk string, or OK to AUTH.

const BODY_BYTES: usize = 200_000;
const VERIFY_SEED: u64 = 42;

#[derive(Clone, Copy)]
pub enum Protocol {
    Http,
    Redis,
}

impl Protocol {
    pub fn named(name: &str) -> Option<Self> {
        match name {
            "http" => Some(Self::Http),
            "redis" => Some(Self::Redis),
            _ => None,
        }
    }

    /// Length of the first whole request in `input`, if there is one yet
    pub fn request_len(self, input: &[u8]) -> Option<usize> {
        match self {
            Self::Http => Some(input.windows(4).position(|window| window == b"\r\n\r\n")? + 4),
            Self::Redis => {
                // *COUNT\r\n, then COUNT times $LENGTH\r\nBYTES\r\n
                let (count, mut at) = redis_number(input, 0, b'*')?;
                for _ in 0..count {
                    let (len, start) = redis_number(input, at, b'$')?;
                    at = start + len + 2;
                }
                (at <= input.len()).then_some(at)
            }
        }
    }

    pub fn answer(self, request: &[u8]) -> Vec<u8> {
        match self {
            Self::Redis if request.starts_with(b"*2\r\n$4\r\nAUTH\r\n") => b"+OK\r\n".to_vec(),
            Self::Redis => format!("$64\r\n{}\r\n", "0123456789abcdef".repeat(4)).into_bytes(),
            Self::Http => {
                let path = request.strip_prefix(b"GET ").expect("not a GET");
                let path = path.split(|byte| *byte == b' ').next().unwrap();
                let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {BODY_BYTES}\r\n\r\n");
                let mut answer = head.into_bytes();
                append_body(&mut answer, path);
                answer
            }
        }
    }
}

/// The number after `kind` at `at`, and where its line ends
fn redis_number(input: &[u8], at: usize, kind: u8) -> Option<(usize, usize)> {
    let line = input.get(at..).filter(|rest| !rest.is_empty())?;
    assert_eq!(line[0], kind, "not a Redis request");
    let end = line.windows(2).position(|window| window == b"\r\n")?;
    let number = std::str::from_utf8(&line[1..end]).unwrap().parse().unwrap();
    Some((number, at + end + 2))
}

fn splitmix64(x: u64) -> u64 {
    let x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    let x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

fn append_body(answer: &mut Vec<u8>, path: &[u8]) {
    const STEP: u64 = 0x9e37_79b9_7f4a_7c15;
    let hash = path.iter().fold(0xcbf2_9ce4_8422_2325, |hash: u64, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x100_0000_01b3)
    });
    let base = splitmix64(VERIFY_SEED ^ hash ^ (BODY_BYTES as u64).wrapping_mul(STEP));
    let end = answer.len() + BODY_BYTES;
    let mut word = base;
    while answer.len() < end {
        answer.extend(splitmix64(word).to_le_bytes());
        word = word.wrapping_add(STEP);
    }
    answer.truncate(end);
}
