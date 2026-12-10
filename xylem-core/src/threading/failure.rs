//! What a worker reports about the connections it lost and about its own
//! failure: the run's results carry the former, and a failed run's failure
//! report both

use crate::connection::ParseFailure;
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use xylem_transport::Closer;

/// The most distinct errors [`LostConnections`] lists
pub const LISTED_LOST_ERRORS: usize = 8;

/// The connections of a traffic group whose peer ended them after setup:
/// it reset or closed them, refused their reconnect, or stopped answering
/// until their transport gave up on them
///
/// The worker closes such a connection without reconnecting, so the run
/// measured fewer connections than configured: the run is invalid.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LostConnections {
    /// How many connections
    pub count: u64,
    /// Their distinct errors, the first [`LISTED_LOST_ERRORS`] to occur,
    /// each with how many connections it ended; the connections of any
    /// other error are only in `count`
    pub errors: Vec<LostConnectionError>,
}

/// One distinct error of [`LostConnections`]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LostConnectionError {
    pub error: String,
    /// Connections it ended
    pub count: u64,
}

impl LostConnections {
    /// Count a connection that `error` ended
    pub fn record(&mut self, error: &str) {
        self.count += 1;
        self.list(error, 1);
    }

    /// Add `other`'s connections, those of another thread of the group
    pub fn merge(&mut self, other: &LostConnections) {
        self.count += other.count;
        for error in &other.errors {
            self.list(&error.error, error.count);
        }
    }

    fn list(&mut self, error: &str, count: u64) {
        if let Some(listed) = self.errors.iter_mut().find(|listed| listed.error == error) {
            listed.count += count;
        } else if self.errors.len() < LISTED_LOST_ERRORS {
            self.errors.push(LostConnectionError { error: error.to_string(), count });
        }
    }

    /// The listed errors and their counts, in one line: `error (2); other`
    pub fn summary(&self) -> String {
        let mut errors: Vec<String> = self
            .errors
            .iter()
            .map(|e| match e.count {
                1 => e.error.clone(),
                n => format!("{} ({n})", e.error),
            })
            .collect();
        let listed: u64 = self.errors.iter().map(|e| e.count).sum();
        if listed < self.count {
            errors.push(format!("{} more", self.count - listed));
        }
        errors.join("; ")
    }
}

/// What failed a run, as far as xylem can tell
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureSource {
    /// A response stream that failed to parse
    Parse,
    /// The peer, by ending a connection while it was in setup or preload
    Peer,
    /// The client itself: its transport ended a connection (an abort of its
    /// own stack), its sockets failed, or it could not be set up (a thread
    /// it cannot pin to its CPU, say)
    Local,
    /// Anything else, a connection error its transport cannot attribute
    /// included
    Undetermined,
}

impl FailureSource {
    /// The source of `error`, by its kind
    pub fn of(error: &crate::Error) -> Self {
        match error {
            crate::Error::Closed(Closer::Peer, _) => FailureSource::Peer,
            crate::Error::Closed(Closer::Local, _)
            | crate::Error::Io(_)
            | crate::Error::Config(_) => FailureSource::Local,
            _ => FailureSource::Undetermined,
        }
    }
}

/// The connection a worker failed at
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailedConnection {
    pub group_id: usize,
    pub connection_id: usize,
    pub local_addr: Option<SocketAddr>,
    pub peer_addr: Option<SocketAddr>,
}

/// Where a connection's response stream failed to parse: the fields of the
/// worker's ERROR line for it, its bytes in hex
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParseFailureReport {
    /// Stream offset of the cursor, at the failing response
    pub stream_offset: u64,
    /// Bytes received from the cursor on, not parsed
    pub unparsed: usize,
    /// Up to 512 bytes right before the cursor, of the read it is in
    pub before_hex: String,
    /// Every unparsed byte from the cursor on
    pub after_hex: String,
    /// The request of the last response matched on the connection
    pub last_matched: Option<String>,
    /// The requests sent longest ago still awaiting responses
    pub oldest_outstanding: Vec<String>,
    /// Requests sent and awaiting responses
    pub outstanding: usize,
    /// Requests queued but not yet taken by the transport
    pub queued: usize,
}

impl ParseFailureReport {
    pub(crate) fn new(failure: &ParseFailure) -> Self {
        Self {
            stream_offset: failure.consumed,
            unparsed: failure.unparsed,
            before_hex: hex::encode(&failure.before),
            after_hex: hex::encode(&failure.after),
            last_matched: failure.last_matched.clone(),
            oldest_outstanding: failure.oldest_outstanding.clone(),
            outstanding: failure.outstanding,
            queued: failure.queued,
        }
    }
}

/// Where and why a worker failed
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerFailure {
    pub thread_id: usize,
    pub source: FailureSource,
    /// The connection it failed at, if its error is one connection's
    pub connection: Option<FailedConnection>,
    /// Where the connection's response stream failed, for a parse failure
    pub parse_failure: Option<ParseFailureReport>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lost_connections_list_their_first_distinct_errors_and_count_the_rest() {
        let mut lost = LostConnections::default();
        for i in 0..LISTED_LOST_ERRORS + 2 {
            lost.record(&format!("error {i}"));
        }
        lost.record("error 0");
        let mut other = LostConnections::default();
        other.record("error 1");
        other.record("error 99");
        lost.merge(&other);
        assert_eq!(lost.count, LISTED_LOST_ERRORS as u64 + 5);
        assert_eq!(lost.errors.len(), LISTED_LOST_ERRORS);
        assert_eq!((lost.errors[0].count, lost.errors[1].count, lost.errors[2].count), (2, 2, 1));
        // Three connections ended by errors past the list
        assert!(lost.summary().starts_with("error 0 (2); error 1 (2); error 2; "));
        assert!(lost.summary().ends_with("; error 7; 3 more"), "{}", lost.summary());
    }

    #[test]
    fn a_failure_s_source_is_its_error_s_kind() {
        use crate::Error;
        for (error, source) in [
            (Error::Closed(Closer::Peer, "reset".into()), FailureSource::Peer),
            (Error::Closed(Closer::Local, "aborted".into()), FailureSource::Local),
            (Error::Io(std::io::Error::other("ENOMEM")), FailureSource::Local),
            (Error::Config("cannot pin".into()), FailureSource::Local),
            (Error::Connection("no reason".into()), FailureSource::Undetermined),
            (Error::Protocol("bad".into()), FailureSource::Undetermined),
        ] {
            assert_eq!(FailureSource::of(&error), source, "{error}");
        }
    }
}
