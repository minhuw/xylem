//! Shared request types used across xylem crates.

/// Request metadata returned alongside request data.
///
/// This struct provides additional information about a request that the
/// protocol generates, allowing the worker to make decisions about how to
/// handle the request (e.g., whether to collect stats).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestMeta {
    /// True if this is a warm-up request (stats should not be collected).
    /// Warm-up requests are used for:
    /// - Protocol handshakes
    /// - Data population/insertion phases
    /// - Cache warming
    pub is_warmup: bool,
    /// True if this is a connection setup request (a handshake, AUTH, ...),
    /// sent once per connection before any other request. Setup requests are
    /// also warmup requests. The worker never records them in the request
    /// dump and they do not advance the connection's intended send schedule,
    /// which restarts once the connection's setup replies have arrived.
    pub is_setup: bool,
    /// True if the server sends a response to this request (the default).
    /// False for one-way fire-and-forget writes such as bulk stream chunks:
    /// the worker does not insert them into the pending response map or arm
    /// response timeouts.
    pub expects_response: bool,
    /// Index of the request's operation in [`crate::Protocol::operations`],
    /// by which its completion and latency are also counted; `None` for a
    /// protocol without operations
    pub operation: Option<u8>,
}

impl Default for RequestMeta {
    #[inline]
    fn default() -> Self {
        Self::measurement()
    }
}

impl RequestMeta {
    /// Create metadata for a normal measurement request.
    #[inline]
    pub fn measurement() -> Self {
        Self {
            is_warmup: false,
            is_setup: false,
            expects_response: true,
            operation: None,
        }
    }

    /// Create metadata for a warm-up request (stats not collected).
    #[inline]
    pub fn warmup() -> Self {
        Self {
            is_warmup: true,
            is_setup: false,
            expects_response: true,
            operation: None,
        }
    }

    /// Create metadata for a connection setup request (stats not collected,
    /// not dumped, not scheduled).
    #[inline]
    pub fn setup() -> Self {
        Self {
            is_warmup: true,
            is_setup: true,
            expects_response: true,
            operation: None,
        }
    }

    /// Create metadata for a one-way measurement write (expects no response).
    #[inline]
    pub fn one_way() -> Self {
        Self {
            is_warmup: false,
            is_setup: false,
            expects_response: false,
            operation: None,
        }
    }

    /// Create metadata for a one-way warm-up write (expects no response, stats not collected).
    #[inline]
    pub fn one_way_warmup() -> Self {
        Self {
            is_warmup: true,
            is_setup: false,
            expects_response: false,
            operation: None,
        }
    }

    /// The same metadata for a request of operation `index` (see
    /// [`Self::operation`])
    #[inline]
    pub fn with_operation(self, index: u8) -> Self {
        Self { operation: Some(index), ..self }
    }
}

/// A complete request containing data, ID, and metadata.
///
/// This struct encapsulates all information needed to send a request,
/// providing a cleaner interface than tuple destructuring.
#[derive(Debug, Clone, PartialEq)]
pub struct Request<ReqId> {
    /// The raw request data to send.
    pub data: Vec<u8>,
    /// Unique identifier for this request.
    pub request_id: ReqId,
    /// Additional metadata about the request.
    pub metadata: RequestMeta,
}

impl<ReqId> Request<ReqId> {
    /// Create a new request.
    pub fn new(data: Vec<u8>, request_id: ReqId, metadata: RequestMeta) -> Self {
        Self { data, request_id, metadata }
    }

    /// Create a measurement request (not warmup).
    pub fn measurement(data: Vec<u8>, request_id: ReqId) -> Self {
        Self {
            data,
            request_id,
            metadata: RequestMeta::measurement(),
        }
    }

    /// Create a warmup request (stats not collected).
    pub fn warmup(data: Vec<u8>, request_id: ReqId) -> Self {
        Self {
            data,
            request_id,
            metadata: RequestMeta::warmup(),
        }
    }

    /// Create a connection setup request (see [`RequestMeta::is_setup`]).
    pub fn setup(data: Vec<u8>, request_id: ReqId) -> Self {
        Self {
            data,
            request_id,
            metadata: RequestMeta::setup(),
        }
    }

    /// Create a one-way measurement request that expects no server response.
    pub fn one_way(data: Vec<u8>, request_id: ReqId) -> Self {
        Self {
            data,
            request_id,
            metadata: RequestMeta::one_way(),
        }
    }

    /// Create a one-way warm-up request that expects no server response.
    pub fn one_way_warmup(data: Vec<u8>, request_id: ReqId) -> Self {
        Self {
            data,
            request_id,
            metadata: RequestMeta::one_way_warmup(),
        }
    }

    /// The same request, of operation `index` (see [`RequestMeta::operation`])
    pub fn with_operation(mut self, index: u8) -> Self {
        self.metadata = self.metadata.with_operation(index);
        self
    }
}
