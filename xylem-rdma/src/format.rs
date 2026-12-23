//! What goes over the wire: the hello and the header of each message
#![forbid(unsafe_code)]

use crate::api::{Rule, HEADER_BYTES};

/// Bytes of a hello, the private data of connecting, accepting and refusing
pub const HELLO_BYTES: usize = 16;
/// Fewest bytes a side must be able to receive in one message
pub const MIN_MESSAGE: u32 = 64;
/// Receive buffers of a connection beyond its slots: 2 for CREDIT, 1 for END
pub const EXTRA_BUFFERS: u32 = 3;

const MAGIC: [u8; 4] = *b"XRS1";
const VERSION: u8 = 1;

/// What each side tells the other before the first message
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Hello {
    /// 0 only in a refusal: no buffers for another connection
    pub slots: u16,
    pub max_message: u32,
}

impl Hello {
    pub fn encode(self) -> [u8; HELLO_BYTES] {
        let mut bytes = [0; HELLO_BYTES];
        bytes[..4].copy_from_slice(&MAGIC);
        bytes[4] = VERSION;
        bytes[6..8].copy_from_slice(&self.slots.to_be_bytes());
        bytes[8..12].copy_from_slice(&self.max_message.to_be_bytes());
        bytes
    }

    /// The hello at the front of a peer's private data, which the connection
    /// manager may have padded with zeros. `Err` says what is wrong with it.
    pub fn decode(data: &[u8]) -> Result<Self, String> {
        let Some(bytes) = data.first_chunk::<HELLO_BYTES>() else {
            return Err(format!("a hello of {} bytes instead of {HELLO_BYTES}", data.len()));
        };
        let [m0, m1, m2, m3, version, flags, s0, s1, b0, b1, b2, b3, reserved @ ..] = *bytes;
        let hello = Self {
            slots: u16::from_be_bytes([s0, s1]),
            max_message: u32::from_be_bytes([b0, b1, b2, b3]),
        };
        if [m0, m1, m2, m3] != MAGIC {
            Err(format!("magic {:02x?} instead of \"XRS1\"", [m0, m1, m2, m3]))
        } else if version != VERSION {
            Err(format!("format version {version} instead of {VERSION}"))
        } else if flags != 0 || reserved != [0; 4] {
            Err(format!("flags {flags:#x} and reserved bytes {reserved:02x?} instead of 0"))
        } else if hello.max_message < MIN_MESSAGE {
            Err(format!("max_message {} below {MIN_MESSAGE}", hello.max_message))
        } else {
            Ok(hello)
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Kind {
    Data = 1,
    Credit = 2,
    End = 3,
}

/// The first 8 bytes of every message
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Header {
    pub kind: Kind,
    pub credits: u16,
    pub length: u32,
}

impl Header {
    pub fn encode(self) -> [u8; HEADER_BYTES as usize] {
        let mut bytes = [0; HEADER_BYTES as usize];
        bytes[0] = self.kind as u8;
        bytes[2..4].copy_from_slice(&self.credits.to_be_bytes());
        bytes[4..].copy_from_slice(&self.length.to_be_bytes());
        bytes
    }

    /// The header of a message of `received` bytes, whose first ones are
    /// `bytes` (meaningless beyond `received`)
    pub fn decode(bytes: [u8; HEADER_BYTES as usize], received: u32) -> Result<Self, Rule> {
        if received < HEADER_BYTES {
            return Err(Rule::Length);
        }
        let [kind, flags, c0, c1, l0, l1, l2, l3] = bytes;
        let kind = match kind {
            1 => Kind::Data,
            2 => Kind::Credit,
            3 => Kind::End,
            _ => return Err(Rule::UnknownType),
        };
        if flags != 0 {
            return Err(Rule::UnknownFlags);
        }
        let credits = u16::from_be_bytes([c0, c1]);
        let length = u32::from_be_bytes([l0, l1, l2, l3]);
        if length != received - HEADER_BYTES || (length > 0) != (kind == Kind::Data) {
            return Err(Rule::Length);
        }
        if kind == Kind::Credit && credits == 0 {
            return Err(Rule::EmptyCredit);
        }
        Ok(Self { kind, credits, length })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_hello_has_the_bytes_of_the_page() {
        let hello = Hello { slots: 0x0102, max_message: 0x0304_0506 };
        let bytes = hello.encode();
        assert_eq!(bytes, *b"XRS1\x01\0\x01\x02\x03\x04\x05\x06\0\0\0\0");
        assert_eq!(Hello::decode(&bytes), Ok(hello));
        // Padded by the connection manager
        let mut padded = [0; 56];
        padded[..16].copy_from_slice(&bytes);
        assert_eq!(Hello::decode(&padded), Ok(hello));
    }

    #[test]
    fn a_wrong_hello_is_refused_with_the_reason() {
        let good = Hello { slots: 1, max_message: 64 }.encode();
        assert!(Hello::decode(&good).is_ok());
        assert!(Hello::decode(&good[..15]).unwrap_err().contains("15 bytes"));
        for (at, value, reason) in [
            (0, b'Y', "magic"),
            (4, 2, "version 2"),
            (5, 1, "flags"),
            (12, 1, "reserved"),
            (15, 1, "reserved"),
            (11, 63, "max_message 63"),
        ] {
            let mut bytes = good;
            bytes[at] = value;
            let error = Hello::decode(&bytes).unwrap_err();
            assert!(error.contains(reason), "byte {at}: {error}");
        }
    }

    #[test]
    fn a_header_has_the_bytes_of_the_page() {
        let header = Header {
            kind: Kind::Data,
            credits: 0x0102,
            length: 0x0304,
        };
        assert_eq!(header.encode(), [1, 0, 1, 2, 0, 0, 3, 4]);
        assert_eq!(Header::decode(header.encode(), 0x0304 + 8), Ok(header));
        for (bytes, received, wanted) in [
            ([2, 0, 0, 1, 0, 0, 0, 0], 8, Ok((Kind::Credit, 1, 0))),
            ([3, 0, 0, 0, 0, 0, 0, 0], 8, Ok((Kind::End, 0, 0))),
            ([1, 0, 0, 0, 0, 0, 0, 1], 9, Ok((Kind::Data, 0, 1))),
            ([0, 0, 0, 0, 0, 0, 0, 0], 8, Err(Rule::UnknownType)),
            ([4, 0, 0, 0, 0, 0, 0, 0], 8, Err(Rule::UnknownType)),
            ([1, 1, 0, 0, 0, 0, 0, 1], 9, Err(Rule::UnknownFlags)),
            ([2, 0, 0, 0, 0, 0, 0, 0], 8, Err(Rule::EmptyCredit)),
            // DATA without a byte, CREDIT and END with one
            ([1, 0, 0, 0, 0, 0, 0, 0], 8, Err(Rule::Length)),
            ([2, 0, 0, 1, 0, 0, 0, 1], 9, Err(Rule::Length)),
            ([3, 0, 0, 0, 0, 0, 0, 1], 9, Err(Rule::Length)),
            // More and fewer bytes than the header says, and half a header
            ([1, 0, 0, 0, 0, 0, 0, 1], 10, Err(Rule::Length)),
            ([1, 0, 0, 0, 0, 0, 0, 2], 9, Err(Rule::Length)),
            ([1, 0, 0, 0, 0, 0, 0, 0], 7, Err(Rule::Length)),
            ([0; 8], 0, Err(Rule::Length)),
        ] {
            let decoded = Header::decode(bytes, received);
            let wanted = wanted.map(|(kind, credits, length)| Header { kind, credits, length });
            assert_eq!(decoded, wanted, "{bytes:?} of {received}");
        }
    }
}
