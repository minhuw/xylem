use std::fmt;

/// Result type alias for Xylem core operations
pub type Result<T> = std::result::Result<T, Error>;

/// Error types for Xylem core operations
#[derive(Debug)]
pub enum Error {
    /// I/O errors from transport layer
    Io(std::io::Error),

    /// Connection errors the transport cannot attribute to the peer or to
    /// itself
    Connection(String),

    /// A connection that ended, and who ended it
    Closed(xylem_transport::Closer, String),

    /// Protocol errors
    Protocol(String),

    /// Configuration errors
    Config(String),

    /// Statistics calculation errors
    Stats(String),

    /// Other errors
    Other(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(e) => write!(f, "I/O error: {e}"),
            Error::Connection(msg) | Error::Closed(_, msg) => write!(f, "Connection error: {msg}"),
            Error::Protocol(msg) => write!(f, "Protocol error: {msg}"),
            Error::Config(msg) => write!(f, "Configuration error: {msg}"),
            Error::Stats(msg) => write!(f, "Statistics error: {msg}"),
            Error::Other(msg) => write!(f, "Error: {msg}"),
        }
    }
}

impl std::error::Error for Error {}

impl Error {
    /// This error with `context` in front of its message, keeping its kind
    pub fn context(self, context: impl fmt::Display) -> Self {
        match self {
            Error::Io(e) => Error::Io(std::io::Error::new(e.kind(), format!("{context}: {e}"))),
            Error::Connection(msg) => Error::Connection(format!("{context}: {msg}")),
            Error::Closed(closer, msg) => Error::Closed(closer, format!("{context}: {msg}")),
            Error::Protocol(msg) => Error::Protocol(format!("{context}: {msg}")),
            Error::Config(msg) => Error::Config(format!("{context}: {msg}")),
            Error::Stats(msg) => Error::Stats(format!("{context}: {msg}")),
            Error::Other(msg) => Error::Other(format!("{context}: {msg}")),
        }
    }
}

impl From<std::io::Error> for Error {
    fn from(err: std::io::Error) -> Self {
        Error::Io(err)
    }
}

impl From<anyhow::Error> for Error {
    fn from(err: anyhow::Error) -> Self {
        Error::Other(err.to_string())
    }
}

impl From<xylem_transport::Error> for Error {
    fn from(err: xylem_transport::Error) -> Self {
        match err {
            xylem_transport::Error::Io(e) => Error::Io(e),
            xylem_transport::Error::Connection(msg) => Error::Connection(msg),
            xylem_transport::Error::Closed(closer, msg) => Error::Closed(closer, msg),
            xylem_transport::Error::Config(msg) => Error::Config(msg),
            xylem_transport::Error::Other(msg) => Error::Other(msg),
        }
    }
}
